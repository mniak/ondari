package ondari_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/channel"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func tag(name string, calls *[]string, mu *sync.Mutex) ondari.Middleware {
	return ondari.MiddlewareFunc(func(next ondari.Handler) ondari.Handler {
		return ondari.HandlerFunc(func(ctx context.Context, request []byte) ([]byte, error) {
			mu.Lock()
			*calls = append(*calls, name)
			mu.Unlock()
			response, err := next.Handle(ctx, append(request, name...))
			return append(response, name...), err
		})
	})
}

func TestChainRunsMiddlewareInOrder(t *testing.T) {
	var calls []string
	var mu sync.Mutex
	h := ondari.Chain(upperCaseHandler, tag("a", &calls, &mu), nil, tag("b", &calls, &mu))

	got, err := h.Handle(context.Background(), []byte("x"))

	require.NoError(t, err)
	assert.Equal(t, "XABba", string(got))
	assert.Equal(t, []string{"a", "b"}, calls)
	same, err := ondari.Chain(upperCaseHandler).Handle(context.Background(), []byte("x"))
	require.NoError(t, err)
	assert.Equal(t, "X", string(same))
}

func TestMiddlewareOnBothSides(t *testing.T) {
	var clientCalls, serverCalls []string
	var mu sync.Mutex
	clientEnd, serverEnd := channel.Pipe()
	serve(t, serverEnd, upperCaseHandler, ondari.WithMiddleware(tag("s", &serverCalls, &mu)))
	c, err := ondari.NewClient(clientEnd, ondari.WithMiddleware(tag("c", &clientCalls, &mu)))
	require.NoError(t, err)
	defer c.Close()

	got, err := c.Send(context.Background(), []byte("x"))

	require.NoError(t, err)
	assert.Equal(t, "XCSsc", string(got))
	assert.Equal(t, []string{"c"}, clientCalls)
	assert.Equal(t, []string{"s"}, serverCalls)
}

func TestServerMiddlewareSeesErrorsBeforeTheErrorResponder(t *testing.T) {
	var seen error
	var mu sync.Mutex
	spy := func(next ondari.Handler) ondari.Handler {
		return ondari.HandlerFunc(func(ctx context.Context, request []byte) ([]byte, error) {
			response, err := next.Handle(ctx, request)
			mu.Lock()
			seen = err
			mu.Unlock()
			return response, err
		})
	}
	clientEnd, serverEnd := channel.Pipe()
	serve(t, serverEnd, ondari.HandlerFunc(func(context.Context, []byte) ([]byte, error) { return nil, errors.New("nope") }),
		ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)),
		ondari.WithMiddleware(ondari.MiddlewareFunc(spy)),
		ondari.WithErrorResponder(ondari.ErrorResponderFunc(func(_ context.Context, _ []byte, err error) []byte { return []byte("ERR " + err.Error()) })),
	)
	client, err := ondari.NewClient(clientEnd, ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)))
	require.NoError(t, err)
	defer client.Close()

	got, err := client.Send(context.Background(), []byte("x"))

	require.NoError(t, err)
	assert.Equal(t, "ERR nope", string(got))
	mu.Lock()
	defer mu.Unlock()
	assert.EqualError(t, seen, "nope")
}

func TestPanickingMiddlewareIsRecovered(t *testing.T) {
	boom := func(ondari.Handler) ondari.Handler {
		return ondari.HandlerFunc(func(context.Context, []byte) ([]byte, error) { panic("boom") })
	}
	clientEnd, serverEnd := channel.Pipe()
	serve(t, serverEnd, upperCaseHandler,
		ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)),
		ondari.WithMiddleware(ondari.MiddlewareFunc(boom)),
		ondari.WithErrorResponder(ondari.ErrorResponderFunc(func(_ context.Context, _ []byte, err error) []byte { return []byte(err.Error()) })),
	)
	client, err := ondari.NewClient(clientEnd, ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)))
	require.NoError(t, err)
	defer client.Close()

	got, err := client.Send(context.Background(), []byte("x"))

	require.NoError(t, err)
	assert.Equal(t, ondari.ErrHandlerPanicked.Error(), string(got))
}

func TestTimeoutMiddleware(t *testing.T) {
	slow := func(ctx context.Context, _ []byte) ([]byte, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	start := time.Now()
	_, err := ondari.Timeout(20*time.Millisecond).Wrap(ondari.HandlerFunc(slow)).Handle(context.Background(), nil)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, time.Since(start), 2*time.Second)

	got, err := ondari.Timeout(0).Wrap(upperCaseHandler).Handle(context.Background(), []byte("x"))
	require.NoError(t, err)
	assert.Equal(t, "X", string(got))
}

func TestLogMiddleware(t *testing.T) {
	var out bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
	failing := func(context.Context, []byte) ([]byte, error) { return nil, errors.New("bad") }

	_, err := ondari.Log(logger, slog.LevelDebug).Wrap(upperCaseHandler).Handle(context.Background(), []byte("abc"))
	require.NoError(t, err)
	_, err = ondari.Log(logger, slog.LevelDebug).Wrap(ondari.HandlerFunc(failing)).Handle(context.Background(), []byte("abc"))
	require.Error(t, err)

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	require.Len(t, lines, 2)
	var ok, failed map[string]any
	require.NoError(t, json.Unmarshal([]byte(lines[0]), &ok))
	require.NoError(t, json.Unmarshal([]byte(lines[1]), &failed))
	assert.Equal(t, "DEBUG", ok["level"])
	assert.Equal(t, float64(3), ok["request_bytes"])
	assert.Equal(t, float64(3), ok["response_bytes"])
	assert.Equal(t, "WARN", failed["level"])
	assert.Equal(t, "bad", failed["error"])
	assert.NotContains(t, out.String(), "abc")

	got, err := ondari.Log(nil, slog.LevelInfo).Wrap(upperCaseHandler).Handle(context.Background(), []byte("x"))
	require.NoError(t, err)
	assert.Equal(t, "X", string(got))
}

func TestForwardBetweenDifferentProtocols(t *testing.T) {
	upstreamProtocol := ondari.Options(
		ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)),
		ondari.WithMux(mux.TagPrefix(4)),
	)
	frontProtocol := ondari.Options(
		ondari.WithFraming(framing.Terminated(framing.Byte('\n'))),
		ondari.WithMux(mux.Sequential()),
	)

	upstreamLn := channel.Listen()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	wg.Add(2)
	go func() {
		defer wg.Done()
		_ = ondari.Serve(ctx, upstreamLn, upperCaseHandler, upstreamProtocol)
	}()
	conn, err := upstreamLn.Dial(ctx)
	require.NoError(t, err)
	upstream, err := ondari.NewClient(conn, upstreamProtocol)
	require.NoError(t, err)
	defer upstream.Close()

	frontLn := channel.Listen()
	go func() {
		defer wg.Done()
		_ = ondari.Serve(ctx, frontLn, ondari.Forward(upstream), frontProtocol)
	}()

	var clients sync.WaitGroup
	for i := range 10 {
		clients.Add(1)
		go func() {
			defer clients.Done()
			conn, err := frontLn.Dial(ctx)
			if !assert.NoError(t, err) {
				return
			}
			c, err := ondari.NewClient(conn, frontProtocol)
			if !assert.NoError(t, err) {
				return
			}
			defer c.Close()
			for j := range 20 {
				msg := []byte{byte('a' + i), byte('a' + j)}
				got, err := c.Send(ctx, msg)
				assert.NoError(t, err)
				assert.Equal(t, strings.ToUpper(string(msg)), string(got))
			}
		}()
	}
	clients.Wait()
}

func TestForwardPassesTheCancellation(t *testing.T) {
	seen := make(chan error, 1)
	upstream := senderFunc(func(ctx context.Context, _ []byte) ([]byte, error) {
		<-ctx.Done()
		seen <- ctx.Err()
		return nil, ctx.Err()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	_, err := ondari.Forward(upstream).Handle(ctx, []byte("x"))

	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.ErrorIs(t, <-seen, context.DeadlineExceeded)
}

func TestForwardToNothing(t *testing.T) {
	_, err := ondari.Forward(nil).Handle(context.Background(), []byte("x"))
	assert.ErrorIs(t, err, ondari.ErrNoUpstream)
}

type senderFunc func(context.Context, []byte) ([]byte, error)

func (f senderFunc) Send(ctx context.Context, request []byte) ([]byte, error) { return f(ctx, request) }

var _ ondari.Sender = (*ondari.Client)(nil)
var _ ondari.Opener = (*channel.Listener)(nil)

func TestClientAndServeOptionsGroupOptions(t *testing.T) {
	var clientCalls, serverCalls []string
	var mu sync.Mutex
	protocol := ondari.Options(ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)))
	clientEnd, serverEnd := channel.Pipe()
	serve(t, serverEnd, upperCaseHandler, ondari.ServeOptions(protocol, ondari.WithMiddleware(tag("s", &serverCalls, &mu))))
	c, err := ondari.NewClient(clientEnd, ondari.ClientOptions(protocol, ondari.WithMiddleware(tag("c", &clientCalls, &mu))))
	require.NoError(t, err)
	defer c.Close()

	got, err := c.Send(context.Background(), []byte("x"))

	require.NoError(t, err)
	assert.Equal(t, "XCSsc", string(got))
}
