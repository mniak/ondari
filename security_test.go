package ondari_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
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

func panicky(_ context.Context, request []byte) ([]byte, error) {
	if string(request) == "boom" {
		panic("internal secret detail")
	}
	return upperCaseHandler(nil, request)
}

var securityMuxes = map[string]func() mux.Strategy{
	"sequential": mux.Sequential,
	"pipelined":  func() mux.Strategy { return mux.Pipelined(0) },
	"tag prefix": func() mux.Strategy { return mux.TagPrefix(4) },
}

func TestHandlerPanicEndsOnlyItsChannel(t *testing.T) {
	for name, m := range securityMuxes {
		t.Run(name, func(t *testing.T) {
			protocol := ondari.Options(ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)), ondari.WithMux(m()))
			clientEnd, serverEnd := testchan.Pair()
			done := serve(t, serverEnd, ondari.HandlerFunc(panicky), protocol)
			c, err := ondari.NewClient(clientEnd, protocol, ondari.WithRequestTimeout(2*time.Second))
			require.NoError(t, err)
			defer c.Close()

			_, err = c.Send(context.Background(), []byte("boom"))

			assert.Error(t, err)
			select {
			case err := <-done:
				assert.ErrorIs(t, err, ondari.ErrHandlerPanicked)
				assert.NotContains(t, err.Error(), "secret")
			case <-time.After(5 * time.Second):
				t.Fatal("ServeConn did not return")
			}
		})
	}
}

func TestHandlerPanicWithErrorResponderKeepsTheChannel(t *testing.T) {
	for name, m := range securityMuxes {
		t.Run(name, func(t *testing.T) {
			var seen error
			protocol := ondari.Options(ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)), ondari.WithMux(m()))
			clientEnd, serverEnd := testchan.Pair()
			serve(t, serverEnd, ondari.HandlerFunc(panicky), protocol, ondari.WithErrorResponder(ondari.ErrorResponderFunc(func(_ context.Context, _ []byte, err error) []byte {
				seen = err
				return []byte("ERR:" + err.Error())
			})))
			c, err := ondari.NewClient(clientEnd, protocol)
			require.NoError(t, err)
			defer c.Close()

			got, err := c.Send(context.Background(), []byte("boom"))
			require.NoError(t, err)
			assert.True(t, errors.Is(seen, ondari.ErrHandlerPanicked))
			assert.False(t, strings.Contains(string(got), "secret"))

			got, err = c.Send(context.Background(), []byte("fine"))
			require.NoError(t, err)
			assert.Equal(t, "FINE", string(got))
		})
	}
}

func TestHandlerPanicDoesNotStopServe(t *testing.T) {
	acceptor := newMemAcceptor()
	protocol := ondari.Options(ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)), ondari.WithMux(mux.TagPrefix(4)))
	startServe(t, acceptor, ondari.HandlerFunc(panicky), protocol)

	victim, err := ondari.NewClient(acceptor.connect(t), protocol, ondari.WithRequestTimeout(2*time.Second))
	require.NoError(t, err)
	defer victim.Close()
	_, err = victim.Send(context.Background(), []byte("boom"))
	assert.Error(t, err)

	other, err := ondari.NewClient(acceptor.connect(t), protocol)
	require.NoError(t, err)
	defer other.Close()
	got, err := other.Send(context.Background(), []byte("still up"))
	require.NoError(t, err)
	assert.Equal(t, "STILL UP", string(got))
}

func TestMaxConcurrentHandlers(t *testing.T) {
	for name, m := range map[string]func() mux.Strategy{
		"pipelined":  func() mux.Strategy { return mux.Pipelined(0) },
		"tag prefix": func() mux.Strategy { return mux.TagPrefix(4) },
	} {
		for _, limit := range []int{0, 2} {
			t.Run(fmt.Sprintf("%s/limit %d", name, limit), func(t *testing.T) {
				release := make(chan struct{})
				var running, peak atomic.Int32
				handler := func(_ context.Context, request []byte) ([]byte, error) {
					n := running.Add(1)
					defer running.Add(-1)
					for {
						p := peak.Load()
						if n <= p || peak.CompareAndSwap(p, n) {
							break
						}
					}
					<-release
					return request, nil
				}
				protocol := ondari.Options(ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)), ondari.WithMux(m()))
				clientEnd, serverEnd := testchan.Pair()
				serve(t, serverEnd, ondari.HandlerFunc(handler), protocol, ondari.WithMaxConcurrentHandlers(limit))
				c, err := ondari.NewClient(clientEnd, protocol)
				require.NoError(t, err)
				defer c.Close()

				const requests = 10
				var wg sync.WaitGroup
				for i := range requests {
					wg.Add(1)
					go func() {
						defer wg.Done()
						in := strconv.Itoa(i)
						got, err := c.Send(context.Background(), []byte(in))
						assert.NoError(t, err)
						assert.Equal(t, in, string(got))
					}()
				}

				want := int32(requests)
				if limit > 0 {
					want = int32(limit)
				}
				require.Eventually(t, func() bool { return peak.Load() == want }, 5*time.Second, 5*time.Millisecond)
				time.Sleep(50 * time.Millisecond)
				assert.Equal(t, want, peak.Load())

				close(release)
				wg.Wait()
			})
		}
	}
}

func TestMaxConcurrentHandlersStopsReadingInsteadOfQueueing(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	var started atomic.Int32
	protocol := ondari.Options(ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)), ondari.WithMux(mux.TagPrefix(4)))
	var frames atomic.Int32
	clientEnd, serverEnd := testchan.Pair()
	serve(t, serverEnd, ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		started.Add(1)
		<-release
		return request, nil
	}), protocol, ondari.WithMaxConcurrentHandlers(1), ondari.WithObserver(framing.ObserverFunc(func(dir framing.Direction, _ []byte) {
		if dir == framing.Inbound {
			frames.Add(1)
		}
	})))
	c, err := ondari.NewClient(clientEnd, protocol)
	require.NoError(t, err)
	defer c.Close()

	for range 20 {
		go c.Send(context.Background(), []byte("x"))
	}
	require.Eventually(t, func() bool { return started.Load() == 1 }, 5*time.Second, 5*time.Millisecond)
	time.Sleep(50 * time.Millisecond)

	assert.Equal(t, int32(1), started.Load())
	assert.LessOrEqual(t, frames.Load(), int32(2))
}

func TestMaxConcurrentHandlersStillStopsOnCancel(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	protocol := ondari.Options(ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)), ondari.WithMux(mux.TagPrefix(4)))
	clientEnd, serverEnd := testchan.Pair()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- ondari.ServeConn(ctx, serverEnd, ondari.HandlerFunc(func(ctx context.Context, request []byte) ([]byte, error) {
			select {
			case <-release:
			case <-ctx.Done():
			}
			return request, nil
		}), protocol, ondari.WithMaxConcurrentHandlers(1))
	}()
	c, err := ondari.NewClient(clientEnd, protocol)
	require.NoError(t, err)
	defer c.Close()
	for range 5 {
		go c.Send(context.Background(), []byte("x"))
	}
	time.Sleep(50 * time.Millisecond)

	cancel()

	select {
	case err := <-done:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("ServeConn did not stop while waiting for a handler slot")
	}
}
