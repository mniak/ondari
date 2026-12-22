package mux_test

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/internal/testchan"
	"github.com/mniak/ondari/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func assertNotSent(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	assert.ErrorIs(t, err, mux.ErrNotSent)
	assert.NotErrorIs(t, err, mux.ErrNoResponse)
}

func assertNoResponse(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	assert.ErrorIs(t, err, mux.ErrNoResponse)
	assert.NotErrorIs(t, err, mux.ErrNotSent)
}

func TestOutcomeAfterClose(t *testing.T) {
	for name, strategy := range strategies() {
		t.Run(name, func(t *testing.T) {
			f := start(t, strategy, upperCaseHandler)
			require.NoError(t, f.requester.Close())

			_, err := f.requester.Send(context.Background(), []byte("x"))

			assertNotSent(t, err)
			assert.ErrorIs(t, err, mux.ErrClosed)
		})
	}
}

func TestOutcomeWithCanceledContext(t *testing.T) {
	for name, strategy := range strategies() {
		t.Run(name, func(t *testing.T) {
			f := start(t, strategy, upperCaseHandler)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			_, err := f.requester.Send(ctx, []byte("x"))

			assertNotSent(t, err)
			assert.ErrorIs(t, err, context.Canceled)
		})
	}
}

func TestOutcomeWhenTheResponseNeverComes(t *testing.T) {
	for name, strategy := range strategies() {
		t.Run(name, func(t *testing.T) {
			f := start(t, strategy, mux.HandlerFunc(func(ctx context.Context, _ []byte) ([]byte, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			}))
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()

			_, err := f.requester.Send(ctx, []byte("x"))

			assertNoResponse(t, err)
			assert.ErrorIs(t, err, context.DeadlineExceeded)
		})
	}
}

func TestOutcomeWhenThePeerHangsUpAfterReading(t *testing.T) {
	for name, strategy := range strategies() {
		t.Run(name, func(t *testing.T) {
			clientLink, serverLink := links(t)
			requester, err := strategy.Requester(clientLink)
			require.NoError(t, err)
			defer requester.Close()
			go func() {
				_, _ = serverLink.Framer.ReadFrame()
				serverLink.Conn.Close()
			}()

			_, err = requester.Send(context.Background(), []byte("x"))

			assertNoResponse(t, err)
			_, err = requester.Send(context.Background(), []byte("again"))
			assertNotSent(t, err)
			assert.ErrorIs(t, err, mux.ErrBroken)
		})
	}
}

func TestOutcomeWhenTheFrameIsRejected(t *testing.T) {
	tiny := framing.LengthPrefix(framing.Uint8)
	for name, strategy := range strategies() {
		t.Run(name, func(t *testing.T) {
			a, b := testchan.Pair()
			defer a.Close()
			defer b.Close()
			requester, err := strategy.Requester(mux.Link{Conn: a, Framer: tiny.NewFramer(a)})
			require.NoError(t, err)
			defer requester.Close()

			_, err = requester.Send(context.Background(), make([]byte, 300))

			assertNotSent(t, err)
			assert.ErrorIs(t, err, framing.ErrRejected)
			assert.NoError(t, requester.Err())
		})
	}
}

func TestOutcomeWhenIDsRunOut(t *testing.T) {
	f := start(t, mux.Tagged(mux.Prefix(1), mux.TagPoolFactoryFunc(func() mux.TagPool { return exhausted{} })), upperCaseHandler)

	_, err := f.requester.Send(context.Background(), []byte("x"))

	assertNotSent(t, err)
	assert.ErrorIs(t, err, mux.ErrTooManyInFlight)
}

type exhausted struct{}

func (exhausted) Acquire() (string, error) { return "", mux.ErrTooManyInFlight }
func (exhausted) Release(string)           {}
func (exhausted) Abandon(string)           {}

func TestOutcomeKeepsTheCause(t *testing.T) {
	cause := errors.New("boom")
	err := mux.NotSent(cause)

	assert.ErrorIs(t, err, cause)
	assert.Equal(t, "boom", err.Error())
	assert.Same(t, err, mux.NoResponse(err))
	assert.NoError(t, mux.NotSent(nil))
}

func TestOutcomeWhenTheChannelIsBusy(t *testing.T) {
	for name, strategy := range strategies() {
		t.Run(name, func(t *testing.T) {
			var blocked *blockingWriteChannel
			client, server := channelLinks(t, func(c io.ReadWriteCloser) io.ReadWriteCloser {
				blocked = newBlockingWriteChannel(c)
				return blocked
			})
			requester := startOver(t, client, server, strategy, upperCaseHandler)
			go requester.Send(context.Background(), []byte("first"))
			select {
			case <-blocked.entered:
			case <-time.After(2 * time.Second):
				t.Fatal("the first request did not start writing")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
			defer cancel()

			_, err := requester.Send(ctx, []byte("second"))

			assertNotSent(t, err)
			assert.ErrorIs(t, err, mux.ErrChannelBusy)
			assert.ErrorIs(t, err, context.DeadlineExceeded)
			assert.NoError(t, requester.Err())
		})
	}
}

func TestOutcomeBusyOnlyWhenWaiting(t *testing.T) {
	for name, strategy := range strategies() {
		t.Run(name, func(t *testing.T) {
			f := start(t, strategy, upperCaseHandler)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			_, err := f.requester.Send(ctx, []byte("x"))

			assertNotSent(t, err)
			assert.NotErrorIs(t, err, mux.ErrChannelBusy)
		})
	}
	f := start(t, mux.TagPrefix(4), mux.HandlerFunc(func(ctx context.Context, _ []byte) ([]byte, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, err := f.requester.Send(ctx, []byte("x"))
	assertNoResponse(t, err)
	assert.NotErrorIs(t, err, mux.ErrChannelBusy)
}

type expiringContext struct {
	context.Context
	done   chan struct{}
	checks *atomic.Int32
}

func newExpiringContext() expiringContext {
	done := make(chan struct{})
	close(done)
	return expiringContext{Context: context.Background(), done: done, checks: new(atomic.Int32)}
}

func (c expiringContext) Done() <-chan struct{} { return c.done }

func (c expiringContext) Err() error {
	if c.checks.Add(1) == 1 {
		return nil
	}
	return context.DeadlineExceeded
}

func TestOutcomeNotBusyWhenTheChannelIsFree(t *testing.T) {
	for name, strategy := range strategies() {
		t.Run(name, func(t *testing.T) {
			for range 50 {
				f := start(t, strategy, upperCaseHandler)

				_, err := f.requester.Send(newExpiringContext(), []byte("x"))

				assert.NotErrorIs(t, err, mux.ErrChannelBusy)
			}
		})
	}
}
