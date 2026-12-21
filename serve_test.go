package ondari_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/internal/testchan"
	"github.com/mniak/ondari/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type memAcceptor struct {
	incoming chan io.ReadWriteCloser
	errs     chan error
	done     chan struct{}
	once     sync.Once
	closes   atomic.Int32
}

func newMemAcceptor() *memAcceptor {
	return &memAcceptor{
		incoming: make(chan io.ReadWriteCloser),
		errs:     make(chan error, 8),
		done:     make(chan struct{}),
	}
}

func (a *memAcceptor) Accept() (io.ReadWriteCloser, error) {
	select {
	case err := <-a.errs:
		return nil, err
	default:
	}
	select {
	case ch := <-a.incoming:
		return ch, nil
	case err := <-a.errs:
		return nil, err
	case <-a.done:
		return nil, io.ErrClosedPipe
	}
}

func (a *memAcceptor) Close() error {
	a.closes.Add(1)
	a.once.Do(func() { close(a.done) })
	return nil
}

func (a *memAcceptor) connect(t *testing.T) io.ReadWriteCloser {
	t.Helper()
	clientEnd, serverEnd := testchan.Pair()
	select {
	case a.incoming <- serverEnd:
	case <-time.After(5 * time.Second):
		t.Fatal("acceptor did not take the channel")
	}
	return clientEnd
}

func startServe(t *testing.T, acceptor ondari.Acceptor, handler ondari.Handler, protocol ondari.Protocol, opts ...ondari.ServeOption) (cancel func(), done <-chan error) {
	t.Helper()
	ctx, cancelCtx := context.WithCancel(context.Background())
	errs := make(chan error, 1)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		errs <- ondari.Serve(ctx, acceptor, handler, protocol, opts...)
	}()
	t.Cleanup(func() {
		cancelCtx()
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Error("Serve did not stop")
		}
	})
	return cancelCtx, errs
}

func TestServeHandlesManyChannelsAtOnce(t *testing.T) {
	acceptor := newMemAcceptor()
	protocol := ondari.NewProtocol(framing.LengthPrefix(framing.Uint16BE), mux.TagPrefix(4))
	startServe(t, acceptor, upperCaseHandler, protocol)

	var wg sync.WaitGroup
	for client := range 5 {
		c, err := ondari.NewClient(acceptor.connect(t), protocol)
		require.NoError(t, err)
		defer c.Close()
		for req := range 20 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				in := fmt.Sprintf("c%d-r%d", client, req)
				got, err := c.Send(context.Background(), []byte(in))
				assert.NoError(t, err)
				assert.Equal(t, strings.ToUpper(in), string(got))
			}()
		}
	}
	wg.Wait()
}

func TestServeChannelsAreIndependent(t *testing.T) {
	acceptor := newMemAcceptor()
	lp := ondari.NewProtocol(framing.LengthPrefix(framing.Uint16BE), mux.Sequential())
	startServe(t, acceptor, upperCaseHandler, lp)

	bad := acceptor.connect(t)
	_, err := bad.Write([]byte{0, 10, 'x'})
	require.NoError(t, err)
	require.NoError(t, bad.Close())

	c, err := ondari.NewClient(acceptor.connect(t), lp)
	require.NoError(t, err)
	defer c.Close()
	got, err := c.Send(context.Background(), []byte("still alive"))
	require.NoError(t, err)
	assert.Equal(t, "STILL ALIVE", string(got))
}

func TestServeShutdownClosesEveryChannel(t *testing.T) {
	acceptor := newMemAcceptor()
	cancel, done := startServe(t, acceptor, upperCaseHandler, raw)

	var clients []*ondari.Client
	for range 3 {
		c, err := ondari.NewClient(acceptor.connect(t), raw)
		require.NoError(t, err)
		defer c.Close()
		_, err = c.Send(context.Background(), []byte("up"))
		require.NoError(t, err)
		clients = append(clients, c)
	}

	cancel()

	select {
	case err := <-done:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not stop")
	}
	assert.GreaterOrEqual(t, acceptor.closes.Load(), int32(1))
	for _, c := range clients {
		_, err := c.Send(context.Background(), []byte("down"))
		assert.Error(t, err)
	}
}

func TestServeWaitsForHandlersThatObserveCancellation(t *testing.T) {
	acceptor := newMemAcceptor()
	started := make(chan struct{})
	var finished atomic.Bool
	cancel, done := startServe(t, acceptor, ondari.HandlerFunc(func(ctx context.Context, _ []byte) ([]byte, error) {
		close(started)
		<-ctx.Done()
		time.Sleep(20 * time.Millisecond)
		finished.Store(true)
		return nil, ctx.Err()
	}), ondari.NewProtocol(framing.Raw(0), mux.TagPrefix(4)))

	c, err := ondari.NewClient(acceptor.connect(t), ondari.NewProtocol(framing.Raw(0), mux.TagPrefix(4)))
	require.NoError(t, err)
	defer c.Close()
	go c.Send(context.Background(), []byte("hang"))
	<-started

	cancel()

	select {
	case <-done:
		assert.True(t, finished.Load())
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not stop")
	}
}

type temporaryError struct{}

func (temporaryError) Error() string   { return "try again" }
func (temporaryError) Temporary() bool { return true }

func TestServeRetriesTemporaryAcceptErrors(t *testing.T) {
	acceptor := newMemAcceptor()
	acceptor.errs <- temporaryError{}
	acceptor.errs <- temporaryError{}
	startServe(t, acceptor, upperCaseHandler, raw)

	c, err := ondari.NewClient(acceptor.connect(t), raw)
	require.NoError(t, err)
	defer c.Close()

	got, err := c.Send(context.Background(), []byte("after hiccups"))
	require.NoError(t, err)
	assert.Equal(t, "AFTER HICCUPS", string(got))
}

func TestServeStopsOnPermanentAcceptErrors(t *testing.T) {
	boom := errors.New("acceptor is gone")
	acceptor := newMemAcceptor()
	acceptor.errs <- boom

	err := ondari.Serve(context.Background(), acceptor, upperCaseHandler, raw)

	assert.ErrorIs(t, err, boom)
	assert.GreaterOrEqual(t, acceptor.closes.Load(), int32(1))
}

func TestServeRejectsInvalidSetups(t *testing.T) {
	tests := map[string]func(ondari.Acceptor) error{
		"nil handler": func(a ondari.Acceptor) error { return ondari.Serve(context.Background(), a, nil, raw) },
		"nil framing": func(a ondari.Acceptor) error {
			return ondari.Serve(context.Background(), a, upperCaseHandler, ondari.NewProtocol(nil, mux.Sequential()))
		},
		"invalid mux": func(a ondari.Acceptor) error {
			return ondari.Serve(context.Background(), a, upperCaseHandler, ondari.NewProtocol(framing.Raw(0), mux.TagPrefix(0)))
		},
	}
	for name, run := range tests {
		t.Run(name, func(t *testing.T) {
			acceptor := newMemAcceptor()
			assert.Error(t, run(acceptor))
			assert.Equal(t, int32(1), acceptor.closes.Load())
		})
	}

	t.Run("nil acceptor", func(t *testing.T) {
		assert.Error(t, ondari.Serve(context.Background(), nil, upperCaseHandler, raw))
	})
}

func TestServeAlreadyCanceled(t *testing.T) {
	acceptor := newMemAcceptor()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := ondari.Serve(ctx, acceptor, upperCaseHandler, raw)

	assert.ErrorIs(t, err, context.Canceled)
}

type closeWaitsForEveryUser struct {
	io.ReadWriteCloser
	calls atomic.Int32
	last  chan struct{}
}

func (c *closeWaitsForEveryUser) Close() error {
	err := c.ReadWriteCloser.Close()
	switch c.calls.Add(1) {
	case 1:
		<-c.last
	case 3:
		close(c.last)
	}
	return err
}

func TestServeDoesNotHoldItsLockWhileClosingChannels(t *testing.T) {
	acceptor := newMemAcceptor()
	cancel, done := startServe(t, acceptor, upperCaseHandler, raw)

	for range 5 {
		clientEnd, serverEnd := testchan.Pair()
		defer clientEnd.Close()
		select {
		case acceptor.incoming <- &closeWaitsForEveryUser{ReadWriteCloser: serverEnd, last: make(chan struct{})}:
		case <-time.After(5 * time.Second):
			t.Fatal("acceptor did not take the channel")
		}
	}
	time.Sleep(20 * time.Millisecond)

	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Serve deadlocked while closing channels")
	}
}
