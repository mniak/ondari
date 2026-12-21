package ondari_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/internal/testchan"
	"github.com/mniak/ondari/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type recordingHandler struct {
	mu       sync.Mutex
	messages []string
}

func (h *recordingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *recordingHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.messages = append(h.messages, r.Message)
	return nil
}

func (h *recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *recordingHandler) WithGroup(string) slog.Handler      { return h }

func (h *recordingHandler) all() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.messages...)
}

func exerciseEverythingThatLogs(t *testing.T, opts ...ondari.Option) {
	t.Helper()
	tagged := ondari.Options(ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)), ondari.WithMux(mux.TagPrefix(4)))

	serveWith := func(handler ondari.Handler) (*ondari.Client, io.ReadWriteCloser) {
		clientEnd, serverEnd := testchan.Pair()
		serveOpts := []ondari.ServeOption{tagged}
		clientOpts := []ondari.ClientOption{tagged, ondari.WithRequestTimeout(time.Second)}
		for _, o := range opts {
			serveOpts = append(serveOpts, o)
			clientOpts = append(clientOpts, o)
		}
		serve(t, serverEnd, handler, serveOpts...)
		c, err := ondari.NewClient(clientEnd, clientOpts...)
		require.NoError(t, err)
		t.Cleanup(func() { c.Close() })
		return c, clientEnd
	}

	c, _ := serveWith(ondari.HandlerFunc(func(context.Context, []byte) ([]byte, error) { return nil, errors.New("handler failed") }))
	_, _ = c.Send(context.Background(), []byte("x"))

	c, _ = serveWith(ondari.HandlerFunc(func(context.Context, []byte) ([]byte, error) { panic("boom") }))
	_, _ = c.Send(context.Background(), []byte("x"))

	clientEnd, serverEnd := testchan.Pair()
	serveOpts := []ondari.ServeOption{tagged}
	clientOpts := []ondari.ClientOption{tagged}
	for _, o := range opts {
		serveOpts = append(serveOpts, o)
		clientOpts = append(clientOpts, o)
	}
	serve(t, serverEnd, upperCaseHandler, serveOpts...)
	raw := framing.LengthPrefix(framing.Uint16BE).NewFramer(clientEnd)
	require.NoError(t, raw.WriteFrame([]byte{1}))

	peerEnd, ourEnd := testchan.Pair()
	ours, err := ondari.NewClient(ourEnd, clientOpts...)
	require.NoError(t, err)
	t.Cleanup(func() { ours.Close() })
	peer := framing.LengthPrefix(framing.Uint16BE).NewFramer(peerEnd)
	require.NoError(t, peer.WriteFrame([]byte{9, 9, 9, 9, 'x'}))
	require.NoError(t, peer.WriteFrame([]byte{1}))

	acceptor := newMemAcceptor()
	acceptor.errs <- temporaryError{}
	acceptOpts := []ondari.ServeOption{}
	for _, o := range opts {
		acceptOpts = append(acceptOpts, o)
	}
	startServe(t, acceptor, upperCaseHandler, acceptOpts...)

	time.Sleep(100 * time.Millisecond)
}

func TestNothingIsLoggedByDefault(t *testing.T) {
	global := &recordingHandler{}
	previous := slog.Default()
	slog.SetDefault(slog.New(global))
	defer slog.SetDefault(previous)
	var std bytes.Buffer
	previousOutput := log.Writer()
	log.SetOutput(&std)
	defer log.SetOutput(previousOutput)

	exerciseEverythingThatLogs(t)

	assert.Empty(t, global.all())
	assert.Empty(t, std.String())
}

func TestLoggersBelongToEachInstance(t *testing.T) {
	global := &recordingHandler{}
	previous := slog.Default()
	slog.SetDefault(slog.New(global))
	defer slog.SetDefault(previous)

	mine := &recordingHandler{}
	exerciseEverythingThatLogs(t, ondari.WithLogger(slog.New(mine)))

	assert.Empty(t, global.all())
	assert.Subset(t, mine.all(), []string{
		"handler failed",
		"handler panicked",
		"dropping request with unreadable tag",
		"dropping response with unreadable tag",
		"dropping response without a waiting request",
		"accept failed, retrying",
	})
}

func TestTwoInstancesNeverShareALogger(t *testing.T) {
	first, second := &recordingHandler{}, &recordingHandler{}
	failing := func(context.Context, []byte) ([]byte, error) { return nil, errors.New("handler failed") }

	for _, h := range []*recordingHandler{first, second} {
		clientEnd, serverEnd := testchan.Pair()
		serve(t, serverEnd, ondari.HandlerFunc(failing), ondari.WithLogger(slog.New(h)))
		c, err := ondari.NewClient(clientEnd, ondari.WithRequestTimeout(time.Second))
		require.NoError(t, err)
		defer c.Close()
		if h == first {
			_, _ = c.Send(context.Background(), []byte("x"))
		}
	}
	time.Sleep(50 * time.Millisecond)

	assert.Equal(t, []string{"handler failed"}, first.all())
	assert.Empty(t, second.all())
}
