package ondari_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/codec"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/internal/testchan"
	"github.com/mniak/ondari/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var upperCaseHandler = ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
	return bytes.ToUpper(request), nil
})

func serve(t *testing.T, channel io.ReadWriteCloser, handler ondari.Handler, opts ...ondari.ServeOption) <-chan error {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		done <- ondari.ServeConn(ctx, channel, handler, opts...)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Error("ServeConn did not stop")
		}
	})
	return done
}

func pair(t *testing.T, handler ondari.Handler, opts ...ondari.Option) *ondari.Client {
	t.Helper()
	clientEnd, serverEnd := testchan.Pair()
	serveOpts := make([]ondari.ServeOption, len(opts))
	clientOpts := make([]ondari.ClientOption, len(opts))
	for i, o := range opts {
		serveOpts[i] = o
		clientOpts[i] = o
	}
	serve(t, serverEnd, handler, serveOpts...)
	c, err := ondari.NewClient(clientEnd, clientOpts...)
	require.NoError(t, err)
	t.Cleanup(func() { c.Close() })
	return c
}

type textIDs struct {
	next atomic.Uint64
}

func (t *textIDs) Acquire() (string, error) { return strconv.FormatUint(t.next.Add(1), 10), nil }
func (t *textIDs) Release(string)           {}
func (t *textIDs) Abandon(string)           {}

type textTagger struct{}

func (textTagger) Wrap(id string, payload []byte) ([]byte, error) {
	return append([]byte(id+":"), payload...), nil
}

func (textTagger) Unwrap(frame []byte) (string, []byte, error) {
	id, payload, ok := bytes.Cut(frame, []byte(":"))
	if !ok {
		return "", nil, errors.New("missing tag separator")
	}
	return string(id), payload, nil
}

func TestEveryFramingWithEveryCompatibleMux(t *testing.T) {
	muxes := map[string]func() mux.Strategy{
		"sequential": mux.Sequential,
		"tag prefix": func() mux.Strategy { return mux.TagPrefix(4) },
		"random tag": func() mux.Strategy { return mux.TagPrefixRandom(2) },
		"text tag": func() mux.Strategy {
			return mux.Tagged(textTagger{}, mux.TagPoolFactoryFunc(func() mux.TagPool { return &textIDs{} }))
		},
		"pipelined": func() mux.Strategy { return mux.Pipelined(0) },
	}
	all := []string{"sequential", "pipelined", "tag prefix", "random tag", "text tag"}
	textSafe := []string{"sequential", "pipelined", "text tag"}
	noID := []string{"sequential", "pipelined"}

	tests := []struct {
		name    string
		framing framing.Factory
		muxes   []string
	}{
		{"length prefix 2B", framing.LengthPrefix(framing.Uint16BE), all},
		{"length prefix 1B", framing.LengthPrefix(framing.Uint8), all},
		{"length prefix LE", framing.LengthPrefix(framing.Uint16LE), all},
		{"delimiter newline", framing.Terminated(framing.Byte('\n')), textSafe},
		{"delimiter crlf", framing.Terminated([]byte{'\r', '\n'}), textSafe},
		{"fixed 8", framing.Fixed(8), noID},
		{"raw", framing.Raw(0), noID},
	}
	for _, tt := range tests {
		for _, mname := range tt.muxes {
			t.Run(tt.name+"/"+mname, func(t *testing.T) {
				c := pair(t, upperCaseHandler, ondari.WithFraming(tt.framing), ondari.WithMux(muxes[mname]()))

				for _, in := range []string{"abcdefgh", "12345678"} {
					got, err := c.Send(context.Background(), []byte(in))
					require.NoError(t, err)
					assert.Equal(t, strings.ToUpper(in), string(got))
				}
			})
		}
	}
}

func TestDefaultsAreRawAndSequential(t *testing.T) {
	c := pair(t, upperCaseHandler)

	got, err := c.Send(context.Background(), []byte("plain"))
	require.NoError(t, err)
	assert.Equal(t, "PLAIN", string(got))
}

func TestConcurrentRequests(t *testing.T) {
	for name, m := range map[string]func() mux.Strategy{"sequential": mux.Sequential, "pipelined": func() mux.Strategy { return mux.Pipelined(0) }, "tag prefix": func() mux.Strategy { return mux.TagPrefix(4) }} {
		t.Run(name, func(t *testing.T) {
			c := pair(t, ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
				time.Sleep(time.Millisecond)
				return append([]byte("re:"), request...), nil
			}), ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)), ondari.WithMux(m()))

			var wg sync.WaitGroup
			for i := range 50 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					in := fmt.Sprintf("r%d", i)
					got, err := c.Send(context.Background(), []byte(in))
					assert.NoError(t, err)
					assert.Equal(t, "re:"+in, string(got))
				}()
			}
			wg.Wait()
		})
	}
}

func TestRejectedRequestsDoNotBreakTheChannel(t *testing.T) {
	t.Run("payload too large for the header", func(t *testing.T) {
		for name, m := range map[string]func() mux.Strategy{"sequential": mux.Sequential, "pipelined": func() mux.Strategy { return mux.Pipelined(0) }, "tag prefix": func() mux.Strategy { return mux.TagPrefix(4) }} {
			t.Run(name, func(t *testing.T) {
				c := pair(t, upperCaseHandler, ondari.WithFraming(framing.LengthPrefix(framing.Uint8)), ondari.WithMux(m()))

				_, err := c.Send(context.Background(), make([]byte, 300))
				assert.ErrorIs(t, err, framing.ErrRejected)
				assert.ErrorIs(t, err, framing.ErrTooLarge)

				got, err := c.Send(context.Background(), []byte("small"))
				require.NoError(t, err)
				assert.Equal(t, "SMALL", string(got))
			})
		}
	})

	t.Run("tag containing the delimiter", func(t *testing.T) {
		c := pair(t, upperCaseHandler, ondari.WithFraming(framing.Terminated(framing.Byte(0))), ondari.WithMux(mux.TagPrefix(1)))

		for range 255 {
			_, err := c.Send(context.Background(), []byte("x"))
			require.NoError(t, err)
		}
		_, err := c.Send(context.Background(), []byte("x"))
		assert.ErrorIs(t, err, framing.ErrDelimiterInPayload)

		got, err := c.Send(context.Background(), []byte("y"))
		require.NoError(t, err)
		assert.Equal(t, "Y", string(got))
	})
}

func TestHandlerErrorWithoutResponderEndsTheConversation(t *testing.T) {
	boom := errors.New("boom")
	clientEnd, serverEnd := testchan.Pair()
	done := serve(t, serverEnd, ondari.HandlerFunc(func(context.Context, []byte) ([]byte, error) { return nil, boom }))
	c, err := ondari.NewClient(clientEnd, ondari.WithRequestTimeout(2*time.Second))
	require.NoError(t, err)
	defer c.Close()

	_, err = c.Send(context.Background(), []byte("x"))

	assert.Error(t, err)
	select {
	case err := <-done:
		assert.ErrorIs(t, err, boom)
	case <-time.After(5 * time.Second):
		t.Fatal("ServeConn did not return")
	}
	assert.ErrorIs(t, c.Err(), mux.ErrBroken)
}

func TestErrorResponderKeepsTheChannelAlive(t *testing.T) {
	for name, m := range map[string]func() mux.Strategy{"sequential": mux.Sequential, "pipelined": func() mux.Strategy { return mux.Pipelined(0) }, "tag prefix": func() mux.Strategy { return mux.TagPrefix(4) }} {
		t.Run(name, func(t *testing.T) {
			clientEnd, serverEnd := testchan.Pair()
			lp := ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE))
			serve(t, serverEnd, ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
				if string(request) == "bad" {
					return nil, errors.New("rejected")
				}
				return upperCaseHandler(nil, request)
			}), lp, ondari.WithMux(m()), ondari.WithErrorResponder(ondari.ErrorResponderFunc(func(_ context.Context, _ []byte, err error) []byte {
				return []byte("ERR:" + err.Error())
			})))
			c, err := ondari.NewClient(clientEnd, lp, ondari.WithMux(m()))
			require.NoError(t, err)
			defer c.Close()

			got, err := c.Send(context.Background(), []byte("bad"))
			require.NoError(t, err)
			assert.Equal(t, "ERR:rejected", string(got))

			got, err = c.Send(context.Background(), []byte("good"))
			require.NoError(t, err)
			assert.Equal(t, "GOOD", string(got))
		})
	}
}

func TestRequestTimeout(t *testing.T) {
	for name, m := range map[string]func() mux.Strategy{"sequential": mux.Sequential, "pipelined": func() mux.Strategy { return mux.Pipelined(0) }, "tag prefix": func() mux.Strategy { return mux.TagPrefix(4) }} {
		t.Run(name, func(t *testing.T) {
			release := make(chan struct{})
			defer close(release)
			clientEnd, serverEnd := testchan.Pair()
			lp := ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE))
			serve(t, serverEnd, ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
				<-release
				return request, nil
			}), lp, ondari.WithMux(m()))
			c, err := ondari.NewClient(clientEnd, lp, ondari.WithMux(m()), ondari.WithRequestTimeout(50*time.Millisecond))
			require.NoError(t, err)
			defer c.Close()

			start := time.Now()
			_, err = c.Send(context.Background(), []byte("slow"))

			assert.ErrorIs(t, err, context.DeadlineExceeded)
			assert.Less(t, time.Since(start), 3*time.Second)
		})
	}
}

func TestRequestTimeoutDoesNotExtendTheCallerDeadline(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	clientEnd, serverEnd := testchan.Pair()
	serve(t, serverEnd, ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		<-release
		return request, nil
	}))
	c, err := ondari.NewClient(clientEnd, ondari.WithRequestTimeout(time.Hour))
	require.NoError(t, err)
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err = c.Send(ctx, []byte("slow"))

	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestClientErrAndClose(t *testing.T) {
	c := pair(t, upperCaseHandler)
	assert.NoError(t, c.Err())

	require.NoError(t, c.Close())

	assert.ErrorIs(t, c.Err(), mux.ErrClosed)
	_, err := c.Send(context.Background(), []byte("x"))
	assert.ErrorIs(t, err, mux.ErrClosed)
}

func TestPeerHangingUpBreaksTheClient(t *testing.T) {
	clientEnd, serverEnd := testchan.Pair()
	c, err := ondari.NewClient(clientEnd, ondari.WithMux(mux.TagPrefix(4)))
	require.NoError(t, err)
	defer c.Close()

	require.NoError(t, serverEnd.Close())

	require.Eventually(t, func() bool { return c.Err() != nil }, 5*time.Second, 5*time.Millisecond)
	_, err = c.Send(context.Background(), []byte("x"))
	assert.ErrorIs(t, err, mux.ErrBroken)
}

func TestNewClientRejectsInvalidSetups(t *testing.T) {
	_, err := ondari.NewClient(nil)
	assert.Error(t, err)

	for name, opt := range map[string]ondari.ClientOption{
		"invalid mux": ondari.WithMux(mux.TagPrefix(0)),
		"nil framing": ondari.WithFraming(nil),
		"nil mux":     ondari.WithMux(nil),
	} {
		t.Run(name, func(t *testing.T) {
			a, b := testchan.Pair()
			_, err := ondari.NewClient(a, opt)
			assert.Error(t, err)
			_, readErr := b.Read(make([]byte, 1))
			assert.ErrorIs(t, readErr, io.EOF)
		})
	}
}

func TestServeConnLifecycle(t *testing.T) {
	t.Run("returns nil when the peer hangs up", func(t *testing.T) {
		clientEnd, serverEnd := testchan.Pair()
		done := make(chan error, 1)
		go func() { done <- ondari.ServeConn(context.Background(), serverEnd, upperCaseHandler) }()

		require.NoError(t, clientEnd.Close())

		select {
		case err := <-done:
			assert.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("ServeConn did not return")
		}
	})

	t.Run("context cancellation closes the channel", func(t *testing.T) {
		clientEnd, serverEnd := testchan.Pair()
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- ondari.ServeConn(ctx, serverEnd, upperCaseHandler) }()

		cancel()

		select {
		case err := <-done:
			assert.ErrorIs(t, err, context.Canceled)
		case <-time.After(5 * time.Second):
			t.Fatal("ServeConn did not return")
		}
		_, err := clientEnd.Read(make([]byte, 1))
		assert.ErrorIs(t, err, io.EOF)
	})

	t.Run("handlers see the cancellation", func(t *testing.T) {
		clientEnd, serverEnd := testchan.Pair()
		ctx, cancel := context.WithCancel(context.Background())
		started := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- ondari.ServeConn(ctx, serverEnd, ondari.HandlerFunc(func(ctx context.Context, _ []byte) ([]byte, error) {
				close(started)
				<-ctx.Done()
				return nil, ctx.Err()
			}), ondari.WithMux(mux.TagPrefix(4)))
		}()
		c, err := ondari.NewClient(clientEnd, ondari.WithMux(mux.TagPrefix(4)))
		require.NoError(t, err)
		defer c.Close()
		go c.Send(context.Background(), []byte("hang"))
		<-started

		cancel()

		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("ServeConn did not stop while a handler was waiting")
		}
	})

	t.Run("invalid setups close the channel", func(t *testing.T) {
		tests := map[string]func(io.ReadWriteCloser) error{
			"nil handler": func(c io.ReadWriteCloser) error { return ondari.ServeConn(context.Background(), c, nil) },
			"invalid mux": func(c io.ReadWriteCloser) error {
				return ondari.ServeConn(context.Background(), c, upperCaseHandler, ondari.WithMux(mux.TagPrefix(0)))
			},
			"nil framing": func(c io.ReadWriteCloser) error {
				return ondari.ServeConn(context.Background(), c, upperCaseHandler, ondari.WithFraming(nil))
			},
		}
		for name, run := range tests {
			t.Run(name, func(t *testing.T) {
				clientEnd, serverEnd := testchan.Pair()
				assert.Error(t, run(serverEnd))
				_, err := clientEnd.Read(make([]byte, 1))
				assert.ErrorIs(t, err, io.EOF)
			})
		}
	})

	t.Run("nil channel", func(t *testing.T) {
		assert.Error(t, ondari.ServeConn(context.Background(), nil, upperCaseHandler))
	})
}

type greeting struct{ name string }

func (g *greeting) MarshalBinary() ([]byte, error) { return []byte(g.name), nil }
func (g *greeting) UnmarshalBinary(b []byte) error { g.name = string(b); return nil }

func TestTypedMessages(t *testing.T) {
	c := pair(t, codec.Handler(codec.Binary[greeting](), codec.String(), func(_ context.Context, g *greeting) (string, error) {
		return "hello, " + g.name, nil
	}), ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)), ondari.WithMux(mux.TagPrefix(4)))

	got, err := codec.NewClient(c, codec.Binary[greeting](), codec.String()).Send(context.Background(), &greeting{name: "world"})

	require.NoError(t, err)
	assert.Equal(t, "hello, world", got)
}

func TestProxyBetweenDifferentPipelines(t *testing.T) {
	var current, peak atomic.Int32
	upstream := pair(t, ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		n := current.Add(1)
		defer current.Add(-1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(time.Millisecond)
		return append([]byte("backend:"), request...), nil
	}), ondari.WithFraming(framing.Terminated(framing.Byte('\n'))))

	middle := pair(t, ondari.HandlerFunc(upstream.Send), ondari.WithFraming(framing.Terminated(framing.Byte(';'))), ondari.WithMux(mux.Pipelined(8)))
	front := pair(t, ondari.HandlerFunc(middle.Send), ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)), ondari.WithMux(mux.TagPrefix(4)))

	var wg sync.WaitGroup
	for i := range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			in := "r" + strconv.Itoa(i)
			got, err := front.Send(context.Background(), []byte(in))
			assert.NoError(t, err)
			assert.Equal(t, "backend:"+in, string(got))
		}()
	}
	wg.Wait()

	assert.Equal(t, int32(1), peak.Load())
}

type frameLog struct {
	mu     sync.Mutex
	frames []string
}

func (l *frameLog) observe(dir framing.Direction, frame []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.frames = append(l.frames, fmt.Sprintf("%s %x", dir, frame))
}

func (l *frameLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.frames...)
}

func TestObserversSeeWholeFramesOnBothSides(t *testing.T) {
	var clientLog, serverLog frameLog
	lp := ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE))
	m := ondari.WithMux(mux.TagPrefix(2))
	clientEnd, serverEnd := testchan.Pair()
	serve(t, serverEnd, upperCaseHandler, lp, m, ondari.WithObserver(framing.ObserverFunc(serverLog.observe)))
	c, err := ondari.NewClient(clientEnd, lp, m, ondari.WithObserver(framing.ObserverFunc(clientLog.observe)))
	require.NoError(t, err)
	defer c.Close()

	_, err = c.Send(context.Background(), []byte("hi"))
	require.NoError(t, err)

	assert.Equal(t, []string{"out 00016869", "in 00014849"}, clientLog.all())
	require.Eventually(t, func() bool { return len(serverLog.all()) == 2 }, 5*time.Second, 5*time.Millisecond)
	assert.Equal(t, []string{"in 00016869", "out 00014849"}, serverLog.all())
}

type safeBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *safeBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *safeBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestDumpObserver(t *testing.T) {
	var buf safeBuffer
	clientEnd, serverEnd := testchan.Pair()
	serve(t, serverEnd, upperCaseHandler)
	c, err := ondari.NewClient(clientEnd, ondari.WithObserver(framing.Dump(&buf)))
	require.NoError(t, err)
	defer c.Close()

	_, err = c.Send(context.Background(), []byte("Ab"))
	require.NoError(t, err)

	assert.Equal(t, ">> 2 bytes\n00000000  41 62                                             |Ab|\n<< 2 bytes\n00000000  41 42                                             |AB|\n", buf.String())
}

func TestOptionsBundleSeveralPieces(t *testing.T) {
	var log frameLog
	protocol := ondari.Options(
		ondari.WithFraming(framing.Enclosed(framing.Byte('['), framing.Byte(']'))),
		ondari.WithMux(mux.TagPrefix(1)),
	)
	clientEnd, serverEnd := testchan.Pair()
	serve(t, serverEnd, upperCaseHandler, protocol)
	c, err := ondari.NewClient(clientEnd, protocol, ondari.WithObserver(framing.ObserverFunc(log.observe)))
	require.NoError(t, err)
	defer c.Close()

	got, err := c.Send(context.Background(), []byte("ab"))
	require.NoError(t, err)

	assert.Equal(t, "AB", string(got))
	assert.Equal(t, []string{"out 016162", "in 014142"}, log.all())
}

func TestLaterOptionsOverrideEarlierOnes(t *testing.T) {
	var log frameLog
	base := ondari.Options(ondari.WithFraming(framing.Terminated(framing.Byte('\n'))), ondari.WithMux(mux.TagPrefix(4)))
	protocol := ondari.Options(base, ondari.WithMux(mux.Sequential()))
	clientEnd, serverEnd := testchan.Pair()
	serve(t, serverEnd, upperCaseHandler, protocol)
	c, err := ondari.NewClient(clientEnd, protocol, ondari.WithObserver(framing.ObserverFunc(log.observe)))
	require.NoError(t, err)
	defer c.Close()

	_, err = c.Send(context.Background(), []byte("x"))
	require.NoError(t, err)

	assert.Equal(t, []string{"out 78", "in 58"}, log.all())
}

func TestBuiltInEnclosedFramingRejectsIDsContainingTheEndDelimiter(t *testing.T) {
	c := pair(t, upperCaseHandler, ondari.Options(
		ondari.WithFraming(framing.Enclosed(framing.Byte('<'), framing.Byte('>'))),
		ondari.WithMux(mux.TagPrefix(4)),
	))

	for i := 1; i <= 61; i++ {
		_, err := c.Send(context.Background(), []byte("ok"))
		require.NoError(t, err, "request %d", i)
	}
	_, err := c.Send(context.Background(), []byte("tag 62 is 00 00 00 3e"))
	assert.ErrorIs(t, err, framing.ErrRejected)
	assert.ErrorIs(t, err, framing.ErrDelimiterInPayload)

	got, err := c.Send(context.Background(), []byte("next"))
	require.NoError(t, err)
	assert.Equal(t, "NEXT", string(got))
}

func TestCorrelationIDOutsideTheDelimiters(t *testing.T) {
	var log frameLog
	protocol := ondari.Options(
		ondari.WithFraming(framing.Prefixed(4, framing.Enclosed(framing.Byte('<'), framing.Byte('>')))),
		ondari.WithMux(mux.TagPrefix(4)),
	)
	clientEnd, serverEnd := testchan.Pair()
	serve(t, serverEnd, upperCaseHandler, protocol)
	c, err := ondari.NewClient(clientEnd, protocol, ondari.WithObserver(framing.ObserverFunc(log.observe)))
	require.NoError(t, err)
	defer c.Close()

	var wg sync.WaitGroup
	for i := range 300 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			in := fmt.Sprintf("m%d", i)
			got, err := c.Send(context.Background(), []byte(in))
			assert.NoError(t, err)
			assert.Equal(t, strings.ToUpper(in), string(got))
		}()
	}
	wg.Wait()

	var sawTag62 bool
	for _, entry := range log.all() {
		if strings.HasPrefix(entry, "out 0000003e") {
			sawTag62 = true
		}
	}
	assert.True(t, sawTag62, "tag 62 contains the end delimiter byte and must still go through")
}
