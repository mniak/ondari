package mux_test

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mniak/ondari/internal/testchan"
	"github.com/mniak/ondari/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPipelinedSendsWithoutWaitingForResponses(t *testing.T) {
	const inFlight = 5
	var arrived sync.WaitGroup
	arrived.Add(inFlight)
	f := start(t, mux.Pipelined(0), mux.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		arrived.Done()
		arrived.Wait()
		return request, nil
	}))

	var wg sync.WaitGroup
	for i := range inFlight {
		wg.Add(1)
		go func() {
			defer wg.Done()
			in := strconv.Itoa(i)
			got, err := f.requester.Send(context.Background(), []byte(in))
			assert.NoError(t, err)
			assert.Equal(t, in, string(got))
		}()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("requests were not all in flight at the same time")
	}
}

func TestPipelinedResponderAnswersInArrivalOrder(t *testing.T) {
	clientLink, serverLink := links(t)
	responder, err := mux.Pipelined(0).Responder(serverLink)
	require.NoError(t, err)
	go responder.Serve(context.Background(), mux.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		n, _ := strconv.Atoi(string(request))
		time.Sleep(time.Duration(5-n) * 10 * time.Millisecond)
		return request, nil
	}))

	for i := range 5 {
		require.NoError(t, clientLink.Framer.WriteFrame([]byte(strconv.Itoa(i))))
	}
	for i := range 5 {
		frame, err := clientLink.Framer.ReadFrame()
		require.NoError(t, err)
		assert.Equal(t, strconv.Itoa(i), string(frame))
	}
}

func TestPipelinedPutsNothingOnTheWireButThePayload(t *testing.T) {
	clientLink, serverLink := links(t)
	requester, err := mux.Pipelined(0).Requester(clientLink)
	require.NoError(t, err)
	defer requester.Close()

	go func() {
		for _, reply := range []string{"one", "two"} {
			frame, err := serverLink.Framer.ReadFrame()
			if err != nil {
				return
			}
			_ = frame
			_ = serverLink.Framer.WriteFrame([]byte(reply))
		}
	}()

	got, err := requester.Send(context.Background(), []byte("a"))
	require.NoError(t, err)
	assert.Equal(t, "one", string(got))
	got, err = requester.Send(context.Background(), []byte("b"))
	require.NoError(t, err)
	assert.Equal(t, "two", string(got))
}

func TestPipelinedTimeoutKeepsTheConnectionAndOrder(t *testing.T) {
	release := make(chan struct{})
	f := start(t, mux.Pipelined(0), mux.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		if string(request) == "slow" {
			<-release
		}
		return append([]byte("re:"), request...), nil
	}))

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := f.requester.Send(ctx, []byte("slow"))
	assert.ErrorIs(t, err, context.DeadlineExceeded)

	fast := make(chan string, 1)
	go func() {
		got, err := f.requester.Send(context.Background(), []byte("fast"))
		if err != nil {
			fast <- err.Error()
			return
		}
		fast <- string(got)
	}()
	time.Sleep(30 * time.Millisecond)
	close(release)

	select {
	case got := <-fast:
		assert.Equal(t, "re:fast", got)
	case <-time.After(5 * time.Second):
		t.Fatal("request after a timeout did not complete")
	}
	assert.NoError(t, f.requester.Err())
}

func TestPipelinedWindowLimitsRequestsInFlight(t *testing.T) {
	release := make(chan struct{})
	var started atomic.Int32
	f := start(t, mux.Pipelined(2), mux.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		started.Add(1)
		<-release
		return request, nil
	}))

	var wg sync.WaitGroup
	for i := range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			in := strconv.Itoa(i)
			got, err := f.requester.Send(context.Background(), []byte(in))
			assert.NoError(t, err)
			assert.Equal(t, in, string(got))
		}()
	}
	require.Eventually(t, func() bool { return started.Load() == 2 }, 5*time.Second, 5*time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(2), started.Load())

	close(release)
	wg.Wait()
	assert.Equal(t, int32(5), started.Load())
}

func TestPipelinedWaitingForTheWindowHonorsTheContext(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	f := start(t, mux.Pipelined(1), mux.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		<-release
		return request, nil
	}))
	go f.requester.Send(context.Background(), []byte("holds the only slot"))
	time.Sleep(30 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := f.requester.Send(ctx, []byte("waits"))

	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.NoError(t, f.requester.Err())
}

func TestPipelinedUnexpectedResponseBreaksTheConnection(t *testing.T) {
	clientLink, serverLink := links(t)
	requester, err := mux.Pipelined(0).Requester(clientLink)
	require.NoError(t, err)
	defer requester.Close()

	require.NoError(t, serverLink.Framer.WriteFrame([]byte("nobody asked")))

	require.Eventually(t, func() bool { return requester.Err() != nil }, 5*time.Second, 5*time.Millisecond)
	assert.ErrorIs(t, requester.Err(), mux.ErrBroken)
	assert.ErrorIs(t, requester.Err(), mux.ErrUnexpectedResponse)
}

func TestPipelinedRemoteCloseFailsAllPendingRequests(t *testing.T) {
	block := make(chan struct{})
	defer close(block)
	f := start(t, mux.Pipelined(0), mux.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		<-block
		return request, nil
	}))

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
}

func TestPipelinedOverChannelWithDeadlines(t *testing.T) {
	a, b := testchan.PairWithDeadlines()
	t.Cleanup(func() { a.Close(); b.Close() })
	requester := startOver(t,
		mux.Link{Conn: a, Framer: lengthPrefixed.NewFramer(a)},
		mux.Link{Conn: b, Framer: lengthPrefixed.NewFramer(b)},
		mux.Pipelined(0), upperCaseHandler)

	got, err := requester.Send(context.Background(), []byte("ok"))

	require.NoError(t, err)
	assert.Equal(t, "OK", string(got))
}

func TestSequentialServesWaitingCallersInArrivalOrder(t *testing.T) {
	release := make(chan struct{})
	var mu sync.Mutex
	var order []string
	f := start(t, mux.Sequential(), mux.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		if string(request) == "first" {
			<-release
		}
		mu.Lock()
		order = append(order, string(request))
		mu.Unlock()
		return request, nil
	}))

	var wg sync.WaitGroup
	call := func(in string) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := f.requester.Send(context.Background(), []byte(in))
			assert.NoError(t, err)
		}()
		time.Sleep(10 * time.Millisecond)
	}
	call("first")
	for i := range 10 {
		call("w" + strconv.Itoa(i))
	}
	close(release)
	wg.Wait()

	want := []string{"first"}
	for i := range 10 {
		want = append(want, "w"+strconv.Itoa(i))
	}
	assert.Equal(t, want, order)
}

func TestSequentialCallerLeavingTheQueueDoesNotBlockTheOthers(t *testing.T) {
	release := make(chan struct{})
	f := start(t, mux.Sequential(), mux.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		if string(request) == "first" {
			<-release
		}
		return request, nil
	}))

	go f.requester.Send(context.Background(), []byte("first"))
	time.Sleep(20 * time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	leaving := make(chan error, 1)
	go func() {
		_, err := f.requester.Send(ctx, []byte("leaves"))
		leaving <- err
	}()
	time.Sleep(10 * time.Millisecond)

	staying := make(chan string, 1)
	go func() {
		got, _ := f.requester.Send(context.Background(), []byte("stays"))
		staying <- string(got)
	}()
	time.Sleep(10 * time.Millisecond)

	cancel()
	assert.ErrorIs(t, <-leaving, context.Canceled)
	close(release)

	select {
	case got := <-staying:
		assert.Equal(t, "stays", got)
	case <-time.After(5 * time.Second):
		t.Fatal("queue got stuck after a caller left")
	}
}
