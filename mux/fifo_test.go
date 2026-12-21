package mux

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFIFOLockGrantsInRequestOrder(t *testing.T) {
	var l fifoLock
	require.NoError(t, l.lock(context.Background()))

	var mu sync.Mutex
	var order []int
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			require.NoError(t, l.lock(context.Background()))
			mu.Lock()
			order = append(order, i)
			mu.Unlock()
			l.unlock()
		}()
		require.Eventually(t, func() bool {
			l.mu.Lock()
			defer l.mu.Unlock()
			return len(l.waiters) == i+1
		}, time.Second, time.Millisecond)
	}
	l.unlock()
	wg.Wait()

	want := make([]int, 20)
	for i := range want {
		want[i] = i
	}
	assert.Equal(t, want, order)
}

func TestFIFOLockCanceledWaiterLeavesTheQueue(t *testing.T) {
	var l fifoLock
	require.NoError(t, l.lock(context.Background()))

	ctx, cancel := context.WithCancel(context.Background())
	errs := make(chan error, 1)
	go func() { errs <- l.lock(ctx) }()
	require.Eventually(t, func() bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		return len(l.waiters) == 1
	}, time.Second, time.Millisecond)

	cancel()
	assert.ErrorIs(t, <-errs, context.Canceled)

	l.unlock()
	require.NoError(t, l.lock(context.Background()))
	l.unlock()
	assert.False(t, l.busy)
}

func TestFIFOLockHandoffRacingWithCancellationIsNotLost(t *testing.T) {
	for range 500 {
		var l fifoLock
		require.NoError(t, l.lock(context.Background()))
		ctx, cancel := context.WithCancel(context.Background())
		errs := make(chan error, 1)
		go func() { errs <- l.lock(ctx) }()
		for {
			l.mu.Lock()
			n := len(l.waiters)
			l.mu.Unlock()
			if n == 1 {
				break
			}
		}

		go cancel()
		l.unlock()
		if err := <-errs; err == nil {
			l.unlock()
		}

		got := make(chan struct{})
		go func() {
			_ = l.lock(context.Background())
			close(got)
		}()
		select {
		case <-got:
		case <-time.After(time.Second):
			t.Fatal("lock was lost after a handoff raced with cancellation")
		}
	}
}

func TestFIFOLockCanceledBeforeWaiting(t *testing.T) {
	var l fifoLock
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	require.NoError(t, l.lock(ctx))
	l.unlock()
}
