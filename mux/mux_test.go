package mux_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/internal/testchan"
	"github.com/mniak/ondari/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var lengthPrefixed = framing.LengthPrefix(framing.Uint16BE)

func links(t *testing.T) (client, server mux.Link) {
	t.Helper()
	a, b := testchan.Pair()
	t.Cleanup(func() {
		a.Close()
		b.Close()
	})
	return mux.Link{Conn: a, Framer: lengthPrefixed.NewFramer(a)}, mux.Link{Conn: b, Framer: lengthPrefixed.NewFramer(b)}
}

type fixture struct {
	requester mux.Requester
	server    mux.Link
	served    chan error
}

func start(t *testing.T, strategy mux.Strategy, handler mux.Handler) *fixture {
	t.Helper()
	clientLink, serverLink := links(t)

	requester, err := strategy.Requester(clientLink)
	require.NoError(t, err)
	responder, err := strategy.Responder(serverLink)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		served <- responder.Serve(ctx, handler)
	}()
	t.Cleanup(func() {
		cancel()
		requester.Close()
		serverLink.Conn.Close()
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Error("responder did not stop")
		}
	})
	return &fixture{requester: requester, server: serverLink, served: served}
}

var upperCaseHandler = mux.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
	return []byte(strings.ToUpper(string(request))), nil
})

func strategies() map[string]mux.Strategy {
	return map[string]mux.Strategy{
		"sequential":    mux.Sequential(),
		"tag prefix":    mux.TagPrefix(4),
		"tag prefix 1B": mux.TagPrefix(1),
		"random prefix": mux.TagPrefixRandom(4),
		"pipelined":     mux.Pipelined(0),
		"pipelined w2":  mux.Pipelined(2),
	}
}

func TestRoundTripAllStrategies(t *testing.T) {
	for name, strategy := range strategies() {
		t.Run(name, func(t *testing.T) {
			f := start(t, strategy, upperCaseHandler)

			for _, in := range []string{"hello", "", "world"} {
				got, err := f.requester.Send(context.Background(), []byte(in))
				require.NoError(t, err)
				assert.Equal(t, strings.ToUpper(in), string(got))
			}
		})
	}
}

func TestConcurrentRequestsAllStrategies(t *testing.T) {
	for name, strategy := range strategies() {
		t.Run(name, func(t *testing.T) {
			f := start(t, strategy, mux.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
				n, _ := strconv.Atoi(string(request))
				time.Sleep(time.Duration(n%5) * time.Millisecond)
				return append([]byte("re:"), request...), nil
			}))

			const workers = 100
			var wg sync.WaitGroup
			errs := make(chan error, workers)
			for i := range workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					got, err := f.requester.Send(context.Background(), []byte(strconv.Itoa(i)))
					if err != nil {
						errs <- err
						return
					}
					if want := "re:" + strconv.Itoa(i); string(got) != want {
						errs <- fmt.Errorf("got %q, want %q", got, want)
					}
				}()
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				t.Error(err)
			}
		})
	}
}

func TestSequentialNeverOverlapsRequests(t *testing.T) {
	var current, peak atomic.Int32
	f := start(t, mux.Sequential(), mux.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		n := current.Add(1)
		defer current.Add(-1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(2 * time.Millisecond)
		return request, nil
	}))

	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := f.requester.Send(context.Background(), []byte("x"))
			assert.NoError(t, err)
		}()
	}
	wg.Wait()

	assert.Equal(t, int32(1), peak.Load())
}

func TestSequentialTimeoutBreaksTheConnection(t *testing.T) {
	release := make(chan struct{})
	f := start(t, mux.Sequential(), mux.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		if string(request) == "slow" {
			<-release
		}
		return request, nil
	}))
	defer close(release)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := f.requester.Send(ctx, []byte("slow"))
	assert.ErrorIs(t, err, context.DeadlineExceeded)

	_, err = f.requester.Send(context.Background(), []byte("next"))
	assert.ErrorIs(t, err, mux.ErrBroken)
}

func TestSequentialCancelWhileWaitingForTurnKeepsTheConnection(t *testing.T) {
	release := make(chan struct{})
	f := start(t, mux.Sequential(), mux.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		if string(request) == "slow" {
			<-release
		}
		return request, nil
	}))

	slow := make(chan error, 1)
	go func() {
		_, err := f.requester.Send(context.Background(), []byte("slow"))
		slow <- err
	}()
	time.Sleep(50 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := f.requester.Send(ctx, []byte("waiting"))
	assert.ErrorIs(t, err, context.DeadlineExceeded)

	close(release)
	require.NoError(t, <-slow)
	got, err := f.requester.Send(context.Background(), []byte("after"))
	require.NoError(t, err)
	assert.Equal(t, "after", string(got))
}

func TestCanceledContextSendsNothing(t *testing.T) {
	for name, strategy := range strategies() {
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int32
			f := start(t, strategy, mux.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
				calls.Add(1)
				return request, nil
			}))

			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			_, err := f.requester.Send(ctx, []byte("x"))
			assert.ErrorIs(t, err, context.Canceled)

			got, err := f.requester.Send(context.Background(), []byte("y"))
			require.NoError(t, err)
			assert.Equal(t, "y", string(got))
			assert.Equal(t, int32(1), calls.Load())
		})
	}
}

func TestRejectedFramesDoNotBreakTheRequester(t *testing.T) {
	small := framing.LengthPrefix(framing.Uint8)
	for name, strategy := range map[string]mux.Strategy{"sequential": mux.Sequential(), "tag prefix": mux.TagPrefix(4), "pipelined": mux.Pipelined(1)} {
		t.Run(name, func(t *testing.T) {
			a, b := testchan.Pair()
			t.Cleanup(func() { a.Close(); b.Close() })
			requester, err := strategy.Requester(mux.Link{Conn: a, Framer: small.NewFramer(a)})
			require.NoError(t, err)
			responder, err := strategy.Responder(mux.Link{Conn: b, Framer: small.NewFramer(b)})
			require.NoError(t, err)
			go responder.Serve(context.Background(), upperCaseHandler)

			_, err = requester.Send(context.Background(), make([]byte, 1000))
			assert.ErrorIs(t, err, framing.ErrRejected)

			got, err := requester.Send(context.Background(), []byte("ok"))
			require.NoError(t, err)
			assert.Equal(t, "OK", string(got))
		})
	}
}

func TestCloseStopsRequester(t *testing.T) {
	for name, strategy := range strategies() {
		t.Run(name, func(t *testing.T) {
			f := start(t, strategy, upperCaseHandler)

			require.NoError(t, f.requester.Close())
			_, err := f.requester.Send(context.Background(), []byte("x"))

			assert.ErrorIs(t, err, mux.ErrClosed)
		})
	}
}

func TestRemoteCloseFailsRequests(t *testing.T) {
	for name, strategy := range strategies() {
		t.Run(name, func(t *testing.T) {
			f := start(t, strategy, upperCaseHandler)
			_, err := f.requester.Send(context.Background(), []byte("warm up"))
			require.NoError(t, err)

			require.NoError(t, f.server.Conn.Close())

			_, err = f.requester.Send(context.Background(), []byte("x"))
			assert.Error(t, err)
			_, err = f.requester.Send(context.Background(), []byte("y"))
			assert.ErrorIs(t, err, mux.ErrBroken)
		})
	}
}

func TestTaggedTimeoutKeepsTheConnectionAndDropsLateResponse(t *testing.T) {
	release := make(chan struct{})
	f := start(t, mux.TagPrefix(4), mux.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		if string(request) == "slow" {
			<-release
		}
		return request, nil
	}))

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := f.requester.Send(ctx, []byte("slow"))
	assert.ErrorIs(t, err, context.DeadlineExceeded)

	got, err := f.requester.Send(context.Background(), []byte("fast"))
	require.NoError(t, err)
	assert.Equal(t, "fast", string(got))

	close(release)
	time.Sleep(50 * time.Millisecond)

	got, err = f.requester.Send(context.Background(), []byte("again"))
	require.NoError(t, err)
	assert.Equal(t, "again", string(got))
}

func TestTaggedResponsesMayArriveOutOfOrder(t *testing.T) {
	firstArrived := make(chan struct{})
	f := start(t, mux.TagPrefix(4), mux.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		if string(request) == "first" {
			close(firstArrived)
			time.Sleep(100 * time.Millisecond)
		} else {
			<-firstArrived
		}
		return request, nil
	}))

	firstDone := make(chan string, 1)
	go func() {
		got, _ := f.requester.Send(context.Background(), []byte("first"))
		firstDone <- string(got)
	}()

	got, err := f.requester.Send(context.Background(), []byte("second"))
	require.NoError(t, err)
	assert.Equal(t, "second", string(got))
	select {
	case <-firstDone:
		t.Fatal("first request finished before the second one")
	default:
	}
	assert.Equal(t, "first", <-firstDone)
}

func TestTaggedRemoteCloseFailsAllPendingRequests(t *testing.T) {
	block := make(chan struct{})
	f := start(t, mux.TagPrefix(4), mux.HandlerFunc(func(ctx context.Context, request []byte) ([]byte, error) {
		<-block
		return request, nil
	}))
	defer close(block)

	const pending = 10
	errs := make(chan error, pending)
	for range pending {
		go func() {
			_, err := f.requester.Send(context.Background(), []byte("x"))
			errs <- err
		}()
	}
	time.Sleep(50 * time.Millisecond)

	require.NoError(t, f.server.Conn.Close())

	for range pending {
		select {
		case err := <-errs:
			assert.ErrorIs(t, err, mux.ErrBroken)
		case <-time.After(5 * time.Second):
			t.Fatal("pending request was not released")
		}
	}
	_, err := f.requester.Send(context.Background(), []byte("later"))
	assert.ErrorIs(t, err, mux.ErrBroken)
}

func TestTaggedCloseFailsPendingRequests(t *testing.T) {
	block := make(chan struct{})
	f := start(t, mux.TagPrefix(4), mux.HandlerFunc(func(ctx context.Context, request []byte) ([]byte, error) {
		<-block
		return request, nil
	}))
	defer close(block)

	errs := make(chan error, 1)
	go func() {
		_, err := f.requester.Send(context.Background(), []byte("x"))
		errs <- err
	}()
	time.Sleep(50 * time.Millisecond)

	require.NoError(t, f.requester.Close())

	select {
	case err := <-errs:
		assert.ErrorIs(t, err, mux.ErrClosed)
	case <-time.After(5 * time.Second):
		t.Fatal("pending request was not released")
	}
}

func TestTaggedRunsHandlersConcurrently(t *testing.T) {
	var arrived sync.WaitGroup
	arrived.Add(2)
	f := start(t, mux.TagPrefix(4), mux.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		arrived.Done()
		arrived.Wait()
		return request, nil
	}))

	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := f.requester.Send(context.Background(), []byte("x"))
			assert.NoError(t, err)
		}()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handlers did not run concurrently")
	}
}

func TestTaggedRunsOutOfIDs(t *testing.T) {
	release := make(chan struct{})
	var started atomic.Int32
	f := start(t, mux.TagPrefix(1), mux.HandlerFunc(func(ctx context.Context, request []byte) ([]byte, error) {
		started.Add(1)
		<-release
		return request, nil
	}))

	const capacity = 256
	var wg sync.WaitGroup
	for range capacity {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := f.requester.Send(context.Background(), []byte("x"))
			assert.NoError(t, err)
		}()
	}
	require.Eventually(t, func() bool { return started.Load() == capacity }, 10*time.Second, 5*time.Millisecond)

	_, err := f.requester.Send(context.Background(), []byte("overflow"))
	assert.ErrorIs(t, err, mux.ErrTooManyInFlight)

	close(release)
	wg.Wait()
	got, err := f.requester.Send(context.Background(), []byte("free again"))
	require.NoError(t, err)
	assert.Equal(t, "free again", string(got))
}

func TestIDPrefixWireFormat(t *testing.T) {
	clientLink, serverLink := links(t)
	requester, err := mux.TagPrefix(4).Requester(clientLink)
	require.NoError(t, err)
	defer requester.Close()

	go func() {
		frame, err := serverLink.Framer.ReadFrame()
		if err != nil {
			return
		}
		_ = serverLink.Framer.WriteFrame(append(frame[:4:4], []byte("pong")...))
	}()

	got, err := requester.Send(context.Background(), []byte("ping"))
	require.NoError(t, err)
	assert.Equal(t, "pong", string(got))
}

func TestIDPrefixRequestsCarryDistinctSequentialIDs(t *testing.T) {
	clientLink, serverLink := links(t)
	requester, err := mux.TagPrefix(4).Requester(clientLink)
	require.NoError(t, err)
	defer requester.Close()

	seen := make(chan []byte, 3)
	go func() {
		for {
			frame, err := serverLink.Framer.ReadFrame()
			if err != nil {
				return
			}
			seen <- frame
			_ = serverLink.Framer.WriteFrame(frame[:4])
		}
	}()

	for range 3 {
		_, err := requester.Send(context.Background(), []byte("p"))
		require.NoError(t, err)
	}
	assert.Equal(t, []byte{0, 0, 0, 1, 'p'}, <-seen)
	assert.Equal(t, []byte{0, 0, 0, 2, 'p'}, <-seen)
	assert.Equal(t, []byte{0, 0, 0, 3, 'p'}, <-seen)
}

func TestTaggedIgnoresUnreadableAndUnexpectedResponses(t *testing.T) {
	clientLink, serverLink := links(t)
	requester, err := mux.TagPrefix(4).Requester(clientLink)
	require.NoError(t, err)
	defer requester.Close()

	go func() {
		frame, err := serverLink.Framer.ReadFrame()
		if err != nil {
			return
		}
		_ = serverLink.Framer.WriteFrame([]byte{1})
		_ = serverLink.Framer.WriteFrame([]byte{9, 9, 9, 9, 'x'})
		_ = serverLink.Framer.WriteFrame(append(frame[:4:4], []byte("ok")...))
	}()

	got, err := requester.Send(context.Background(), []byte("req"))
	require.NoError(t, err)
	assert.Equal(t, "ok", string(got))
}

func TestTaggedResponderIgnoresRequestsWithoutID(t *testing.T) {
	clientLink, serverLink := links(t)
	responder, err := mux.TagPrefix(4).Responder(serverLink)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go responder.Serve(ctx, upperCaseHandler)

	require.NoError(t, clientLink.Framer.WriteFrame([]byte{1, 2}))
	require.NoError(t, clientLink.Framer.WriteFrame([]byte{0, 0, 0, 7, 'o', 'k'}))

	frame, err := clientLink.Framer.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, []byte{0, 0, 0, 7, 'O', 'K'}, frame)
}

type decimalIDs struct {
	mu       sync.Mutex
	next     uint64
	inFlight map[string]bool
}

func newDecimalIDs() mux.TagPool { return &decimalIDs{inFlight: map[string]bool{}} }

func (d *decimalIDs) Acquire() (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.next++
	tag := strconv.FormatUint(d.next, 10)
	d.inFlight[tag] = true
	return tag, nil
}

func (d *decimalIDs) Release(tag string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.inFlight, tag)
}

func (d *decimalIDs) Abandon(tag string) { d.Release(tag) }

type suffixTagger struct{}

func (suffixTagger) Wrap(tag string, payload []byte) ([]byte, error) {
	return append(append(append([]byte{}, payload...), '#'), tag...), nil
}

func (suffixTagger) Unwrap(frame []byte) (string, []byte, error) {
	i := strings.LastIndexByte(string(frame), '#')
	if i < 0 {
		return "", nil, errors.New("no tag")
	}
	return string(frame[i+1:]), frame[:i], nil
}

func TestCustomTaggerAndIDs(t *testing.T) {
	f := start(t, mux.Tagged(suffixTagger{}, mux.TagPoolFactoryFunc(newDecimalIDs)), upperCaseHandler)

	var wg sync.WaitGroup
	for i := range 30 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			in := "msg" + strconv.Itoa(i)
			got, err := f.requester.Send(context.Background(), []byte(in))
			assert.NoError(t, err)
			assert.Equal(t, strings.ToUpper(in), string(got))
		}()
	}
	wg.Wait()
}

type failingPool struct{}

func (failingPool) Acquire() (string, error) { return "", errors.New("no pool today") }
func (failingPool) Release(string)           {}
func (failingPool) Abandon(string)           {}

func TestIDAllocatorFailingToCreateIDs(t *testing.T) {
	f := start(t, mux.Tagged(suffixTagger{}, mux.TagPoolFactoryFunc(func() mux.TagPool { return failingPool{} })), upperCaseHandler)
	_, err := f.requester.Send(context.Background(), []byte("x"))
	assert.ErrorContains(t, err, "no pool today")
	assert.NoError(t, f.requester.Err())
}

type constantIDs struct{}

func (constantIDs) Acquire() (string, error) { return "same", nil }
func (constantIDs) Release(string)           {}
func (constantIDs) Abandon(string)           {}

func TestIDAllocatorHandingOutAnIDInUse(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	f := start(t, mux.Tagged(suffixTagger{}, mux.TagPoolFactoryFunc(func() mux.TagPool { return constantIDs{} })), mux.HandlerFunc(func(_ context.Context, r []byte) ([]byte, error) {
		<-release
		return r, nil
	}))
	go f.requester.Send(context.Background(), []byte("first"))
	time.Sleep(20 * time.Millisecond)

	_, err := f.requester.Send(context.Background(), []byte("second"))

	assert.ErrorIs(t, err, mux.ErrTagInUse)
}

func TestPrefixTaggerRefusesIDsOfTheWrongSize(t *testing.T) {
	f := start(t, mux.Tagged(mux.Prefix(4), mux.SequentialTags(2)), upperCaseHandler)

	_, err := f.requester.Send(context.Background(), []byte("x"))

	assert.ErrorContains(t, err, "the prefix needs 4")
	assert.NoError(t, f.requester.Err())
}

func TestHandlerErrorStopsServing(t *testing.T) {
	boom := errors.New("boom")
	for name, strategy := range strategies() {
		t.Run(name, func(t *testing.T) {
			f := start(t, strategy, mux.HandlerFunc(func(context.Context, []byte) ([]byte, error) { return nil, boom }))

			errs := make(chan error, 1)
			go func() {
				_, err := f.requester.Send(context.Background(), []byte("x"))
				errs <- err
			}()

			select {
			case err := <-f.served:
				assert.ErrorIs(t, err, boom)
			case <-time.After(5 * time.Second):
				t.Fatal("responder kept serving after a handler error")
			}
			select {
			case err := <-errs:
				assert.Error(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("request was not released")
			}
		})
	}
}

func TestResponderReturnsNilWhenPeerCloses(t *testing.T) {
	for name, strategy := range strategies() {
		t.Run(name, func(t *testing.T) {
			f := start(t, strategy, upperCaseHandler)
			require.NoError(t, f.requester.Close())

			select {
			case err := <-f.served:
				assert.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("responder did not stop")
			}
		})
	}
}

func TestResponderStopsOnContextCancel(t *testing.T) {
	for name, strategy := range strategies() {
		t.Run(name, func(t *testing.T) {
			_, serverLink := links(t)
			responder, err := strategy.Responder(serverLink)
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(context.Background())
			served := make(chan error, 1)
			go func() { served <- responder.Serve(ctx, upperCaseHandler) }()
			time.Sleep(20 * time.Millisecond)
			cancel()
			serverLink.Conn.Close()

			select {
			case err := <-served:
				assert.ErrorIs(t, err, context.Canceled)
			case <-time.After(5 * time.Second):
				t.Fatal("responder did not stop")
			}
		})
	}
}

func TestTaggedHandlerSeesCancellationWhenConnectionEnds(t *testing.T) {
	seen := make(chan error, 1)
	started := make(chan struct{})
	f := start(t, mux.TagPrefix(4), mux.HandlerFunc(func(ctx context.Context, request []byte) ([]byte, error) {
		close(started)
		<-ctx.Done()
		seen <- ctx.Err()
		return nil, ctx.Err()
	}))

	go f.requester.Send(context.Background(), []byte("x"))
	<-started
	require.NoError(t, f.requester.Close())

	select {
	case err := <-seen:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("handler context was not canceled")
	}
}

func TestAllocatorFactoryReturningNilFailsOnlyTheRequester(t *testing.T) {
	clientLink, serverLink := links(t)
	strategy := mux.Tagged(mux.Prefix(4), mux.TagPoolFactoryFunc(func() mux.TagPool { return nil }))

	_, err := strategy.Requester(clientLink)
	assert.Error(t, err)
	_, err = strategy.Responder(serverLink)
	assert.NoError(t, err)
}

func TestInvalidStrategies(t *testing.T) {
	clientLink, serverLink := links(t)
	tests := map[string]mux.Strategy{
		"zero tag prefix":     mux.TagPrefix(0),
		"negative tag prefix": mux.TagPrefixRandom(-1),
		"nil tagger":          mux.Tagged(nil, mux.SequentialTags(4)),
		"nil pool":            mux.Tagged(mux.Prefix(4), nil),
	}
	for name, strategy := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := strategy.Requester(clientLink)
			assert.Error(t, err)
			_, err = strategy.Responder(serverLink)
			assert.Error(t, err)
		})
	}
}

type blockingWriteChannel struct {
	io.ReadWriteCloser
	closed  chan struct{}
	once    sync.Once
	entered chan struct{}
}

func newBlockingWriteChannel(inner io.ReadWriteCloser) *blockingWriteChannel {
	return &blockingWriteChannel{ReadWriteCloser: inner, closed: make(chan struct{}), entered: make(chan struct{}, 1)}
}

func (c *blockingWriteChannel) Write([]byte) (int, error) {
	select {
	case c.entered <- struct{}{}:
	default:
	}
	<-c.closed
	return 0, io.ErrClosedPipe
}

func (c *blockingWriteChannel) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.ReadWriteCloser.Close()
}

type failingDeadlineChannel struct {
	io.ReadWriteCloser
}

func (failingDeadlineChannel) SetDeadline(time.Time) error      { return os.ErrNoDeadline }
func (failingDeadlineChannel) SetReadDeadline(time.Time) error  { return os.ErrNoDeadline }
func (failingDeadlineChannel) SetWriteDeadline(time.Time) error { return os.ErrNoDeadline }

func channelLinks(t *testing.T, wrap func(io.ReadWriteCloser) io.ReadWriteCloser) (client, server mux.Link) {
	t.Helper()
	a, b := testchan.Pair()
	a = wrap(a)
	t.Cleanup(func() {
		a.Close()
		b.Close()
	})
	return mux.Link{Conn: a, Framer: lengthPrefixed.NewFramer(a)}, mux.Link{Conn: b, Framer: lengthPrefixed.NewFramer(b)}
}

func startOver(t *testing.T, client, server mux.Link, strategy mux.Strategy, handler mux.Handler) mux.Requester {
	t.Helper()
	requester, err := strategy.Requester(client)
	require.NoError(t, err)
	responder, err := strategy.Responder(server)
	require.NoError(t, err)
	go responder.Serve(context.Background(), handler)
	t.Cleanup(func() { requester.Close() })
	return requester
}

func TestChannelsWithoutDeadlines(t *testing.T) {
	wraps := map[string]func(io.ReadWriteCloser) io.ReadWriteCloser{
		"no deadline methods":      func(c io.ReadWriteCloser) io.ReadWriteCloser { return c },
		"deadline methods failing": func(c io.ReadWriteCloser) io.ReadWriteCloser { return failingDeadlineChannel{c} },
	}
	for wname, wrap := range wraps {
		for sname, strategy := range strategies() {
			t.Run(wname+"/"+sname, func(t *testing.T) {
				client, server := channelLinks(t, wrap)
				requester := startOver(t, client, server, strategy, upperCaseHandler)

				var wg sync.WaitGroup
				for i := range 30 {
					wg.Add(1)
					go func() {
						defer wg.Done()
						in := "msg" + strconv.Itoa(i)
						got, err := requester.Send(context.Background(), []byte(in))
						assert.NoError(t, err)
						assert.Equal(t, strings.ToUpper(in), string(got))
					}()
				}
				wg.Wait()
			})
		}
	}
}

func TestSequentialTimeoutOnChannelsWithoutDeadlines(t *testing.T) {
	wraps := map[string]func(io.ReadWriteCloser) io.ReadWriteCloser{
		"no deadline methods":      func(c io.ReadWriteCloser) io.ReadWriteCloser { return c },
		"deadline methods failing": func(c io.ReadWriteCloser) io.ReadWriteCloser { return failingDeadlineChannel{c} },
	}
	for name, wrap := range wraps {
		t.Run(name, func(t *testing.T) {
			release := make(chan struct{})
			defer close(release)
			client, server := channelLinks(t, wrap)
			requester := startOver(t, client, server, mux.Sequential(), mux.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
				<-release
				return request, nil
			}))

			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			start := time.Now()
			_, err := requester.Send(ctx, []byte("slow"))

			assert.ErrorIs(t, err, context.DeadlineExceeded)
			assert.Less(t, time.Since(start), 3*time.Second)
			_, err = requester.Send(context.Background(), []byte("next"))
			assert.ErrorIs(t, err, mux.ErrBroken)
		})
	}
}

func TestBlockedWriteIsInterruptedByContext(t *testing.T) {
	for name, strategy := range map[string]mux.Strategy{"sequential": mux.Sequential(), "tag prefix": mux.TagPrefix(4), "pipelined": mux.Pipelined(0)} {
		t.Run(name, func(t *testing.T) {
			a, b := testchan.Pair()
			blocking := newBlockingWriteChannel(a)
			t.Cleanup(func() { blocking.Close(); b.Close() })
			requester, err := strategy.Requester(mux.Link{Conn: blocking, Framer: lengthPrefixed.NewFramer(blocking)})
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			start := time.Now()
			_, err = requester.Send(ctx, []byte("stuck"))

			assert.ErrorIs(t, err, context.DeadlineExceeded)
			assert.Less(t, time.Since(start), 3*time.Second)
			_, err = requester.Send(context.Background(), []byte("next"))
			assert.ErrorIs(t, err, mux.ErrBroken)
		})
	}
}

func TestTaggedCallersWaitingForTheWriterHonorTheirContext(t *testing.T) {
	a, b := testchan.Pair()
	blocking := newBlockingWriteChannel(a)
	t.Cleanup(func() { blocking.Close(); b.Close() })
	requester, err := mux.TagPrefix(4).Requester(mux.Link{Conn: blocking, Framer: lengthPrefixed.NewFramer(blocking)})
	require.NoError(t, err)

	go requester.Send(context.Background(), []byte("holds the writer"))
	<-blocking.entered

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err = requester.Send(ctx, []byte("waits"))

	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestErrReportsUnusableRequesters(t *testing.T) {
	for name, strategy := range strategies() {
		t.Run(name, func(t *testing.T) {
			f := start(t, strategy, upperCaseHandler)
			_, err := f.requester.Send(context.Background(), []byte("x"))
			require.NoError(t, err)
			assert.NoError(t, f.requester.Err())

			require.NoError(t, f.server.Conn.Close())
			_, _ = f.requester.Send(context.Background(), []byte("y"))

			assert.ErrorIs(t, f.requester.Err(), mux.ErrBroken)
		})
	}
}

func TestErrAfterClose(t *testing.T) {
	for name, strategy := range strategies() {
		t.Run(name, func(t *testing.T) {
			f := start(t, strategy, upperCaseHandler)
			require.NoError(t, f.requester.Close())
			assert.ErrorIs(t, f.requester.Err(), mux.ErrClosed)
		})
	}
}

func TestSequentialInterruptsThroughDeadlinesWhenAvailable(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	a, b := testchan.PairWithDeadlines()
	t.Cleanup(func() { a.Close(); b.Close() })
	requester := startOver(t,
		mux.Link{Conn: a, Framer: lengthPrefixed.NewFramer(a)},
		mux.Link{Conn: b, Framer: lengthPrefixed.NewFramer(b)},
		mux.Sequential(),
		mux.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
			<-release
			return request, nil
		}))

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := requester.Send(ctx, []byte("slow"))

	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.ErrorIs(t, err, os.ErrDeadlineExceeded)
	assert.Less(t, time.Since(start), 3*time.Second)
	calls := a.DeadlineCalls()
	require.Len(t, calls, 2)
	assert.Equal(t, time.Unix(1, 0), calls[0])
	assert.True(t, calls[1].IsZero())
}

func TestDeadlinesAreLeftAloneWhenTheContextDoesNotFire(t *testing.T) {
	a, b := testchan.PairWithDeadlines()
	t.Cleanup(func() { a.Close(); b.Close() })
	requester := startOver(t,
		mux.Link{Conn: a, Framer: lengthPrefixed.NewFramer(a)},
		mux.Link{Conn: b, Framer: lengthPrefixed.NewFramer(b)},
		mux.Sequential(), upperCaseHandler)

	ctx, cancel := context.WithCancel(context.Background())
	got, err := requester.Send(ctx, []byte("quick"))
	cancel()

	require.NoError(t, err)
	assert.Equal(t, "QUICK", string(got))
	time.Sleep(20 * time.Millisecond)
	assert.Empty(t, a.DeadlineCalls())
	got, err = requester.Send(context.Background(), []byte("again"))
	require.NoError(t, err)
	assert.Equal(t, "AGAIN", string(got))
}

func TestQuarantinedIDsAreNotReusedUntilTheirResponseArrives(t *testing.T) {
	release := make(chan struct{})
	f := start(t, mux.Tagged(mux.Prefix(1), mux.Quarantine(mux.SequentialTags(1), time.Hour)), mux.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		switch string(request) {
		case "A":
			<-release
			return []byte("answer for A"), nil
		case "B":
			time.Sleep(100 * time.Millisecond)
			return []byte("answer for B"), nil
		}
		return request, nil
	}))

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := f.requester.Send(ctx, []byte("A"))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	for range 255 {
		_, err := f.requester.Send(context.Background(), []byte("filler"))
		require.NoError(t, err)
	}

	got := make(chan string, 1)
	go func() {
		r, err := f.requester.Send(context.Background(), []byte("B"))
		if err != nil {
			got <- err.Error()
			return
		}
		got <- string(r)
	}()
	time.Sleep(20 * time.Millisecond)
	close(release)

	select {
	case r := <-got:
		assert.Equal(t, "answer for B", r)
	case <-time.After(5 * time.Second):
		t.Fatal("request B did not complete")
	}
}

func TestQuarantinedIDIsFreedOnceItsLateResponseArrives(t *testing.T) {
	release := make(chan struct{})
	var mu sync.Mutex
	seen := map[byte]int{}
	clientLink, serverLink := links(t)
	requester, err := mux.Tagged(mux.Prefix(1), mux.Quarantine(mux.SequentialTags(1), time.Hour)).Requester(clientLink)
	require.NoError(t, err)
	defer requester.Close()
	go func() {
		for {
			frame, err := serverLink.Framer.ReadFrame()
			if err != nil {
				return
			}
			mu.Lock()
			seen[frame[0]]++
			mu.Unlock()
			if string(frame[1:]) == "slow" {
				go func() {
					<-release
					_ = serverLink.Framer.WriteFrame(frame)
				}()
				continue
			}
			_ = serverLink.Framer.WriteFrame(frame)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err = requester.Send(ctx, []byte("slow"))
	require.ErrorIs(t, err, context.DeadlineExceeded)

	for range 600 {
		_, err := requester.Send(context.Background(), []byte("x"))
		require.NoError(t, err)
	}
	mu.Lock()
	assert.Equal(t, 1, seen[1], "tag 1 stays reserved while its response is pending")
	mu.Unlock()

	close(release)
	time.Sleep(50 * time.Millisecond)
	for range 600 {
		_, err := requester.Send(context.Background(), []byte("x"))
		require.NoError(t, err)
	}
	mu.Lock()
	assert.Greater(t, seen[1], 1, "tag 1 is reused after the late response arrived")
	mu.Unlock()
}

type idServer struct {
	mu      sync.Mutex
	seen    map[byte]int
	release chan struct{}
}

func serveIDs(t *testing.T, strategy mux.Strategy) (mux.Requester, *idServer) {
	t.Helper()
	srv := &idServer{seen: map[byte]int{}, release: make(chan struct{})}
	clientLink, serverLink := links(t)
	requester, err := strategy.Requester(clientLink)
	require.NoError(t, err)
	t.Cleanup(func() { requester.Close() })
	go func() {
		for {
			frame, err := serverLink.Framer.ReadFrame()
			if err != nil {
				return
			}
			srv.mu.Lock()
			srv.seen[frame[0]]++
			srv.mu.Unlock()
			if string(frame[1:]) == "slow" {
				go func() {
					<-srv.release
					_ = serverLink.Framer.WriteFrame(frame)
				}()
				continue
			}
			_ = serverLink.Framer.WriteFrame(frame)
		}
	}()
	return requester, srv
}

func (s *idServer) uses(tag byte) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seen[tag]
}

func abandonSlowRequest(t *testing.T, requester mux.Requester) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := requester.Send(ctx, []byte("slow"))
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func sendMany(t *testing.T, requester mux.Requester, n int) {
	t.Helper()
	for range n {
		_, err := requester.Send(context.Background(), []byte("x"))
		require.NoError(t, err)
	}
}

func TestSequentialIDsReuseAnAbandonedIDOnlyAfterWrappingAround(t *testing.T) {
	requester, srv := serveIDs(t, mux.TagPrefix(1))
	defer close(srv.release)

	abandonSlowRequest(t, requester)
	sendMany(t, requester, 254)
	assert.Equal(t, 1, srv.uses(1), "the counter has not wrapped yet")

	sendMany(t, requester, 2)
	assert.Equal(t, 2, srv.uses(1), "after wrapping, the abandoned tag is used again")
}

func TestQuarantineReleasesAnAbandonedIDAfterItsDuration(t *testing.T) {
	requester, srv := serveIDs(t, mux.Tagged(mux.Prefix(1), mux.Quarantine(mux.SequentialTags(1), 100*time.Millisecond)))
	defer close(srv.release)

	abandonSlowRequest(t, requester)
	sendMany(t, requester, 600)
	assert.Equal(t, 1, srv.uses(1), "still quarantined")

	time.Sleep(200 * time.Millisecond)
	sendMany(t, requester, 600)
	assert.Greater(t, srv.uses(1), 1, "released once the quarantine ended")
}

func TestRandomIDsKeepAnAbandonedIDUntilItsResponseArrives(t *testing.T) {
	requester, srv := serveIDs(t, mux.TagPrefixRandom(1))

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := requester.Send(ctx, []byte("slow"))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	var abandoned byte
	srv.mu.Lock()
	for tag := range srv.seen {
		abandoned = tag
	}
	srv.mu.Unlock()

	sendMany(t, requester, 2000)
	assert.Equal(t, 1, srv.uses(abandoned), "reserved while the response is pending")

	close(srv.release)
	time.Sleep(50 * time.Millisecond)
	sendMany(t, requester, 2000)
	assert.Greater(t, srv.uses(abandoned), 1, "free once the late response arrived")
}
