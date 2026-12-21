package mux_test

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/mniak/ondari/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func acquire(t *testing.T, pool mux.TagPool) string {
	t.Helper()
	tag, err := pool.Acquire()
	require.NoError(t, err)
	return tag
}

func TestSequentialIDs(t *testing.T) {
	t.Run("big endian counter of the given size", func(t *testing.T) {
		pool := mux.SequentialTags(4).NewPool()
		assert.Equal(t, "\x00\x00\x00\x01", acquire(t, pool))
		assert.Equal(t, "\x00\x00\x00\x02", acquire(t, pool))
	})

	t.Run("every channel gets its own counter", func(t *testing.T) {
		factory := mux.SequentialTags(2)
		a, b := factory.NewPool(), factory.NewPool()
		assert.Equal(t, "\x00\x01", acquire(t, a))
		assert.Equal(t, "\x00\x01", acquire(t, b))
	})

	t.Run("wraps around and skips pool still in flight", func(t *testing.T) {
		pool := mux.SequentialTags(1).NewPool()
		first := acquire(t, pool)
		for range 254 {
			pool.Release(acquire(t, pool))
		}
		assert.Equal(t, "\x00", acquire(t, pool))
		assert.Equal(t, "\x02", acquire(t, pool), "tag 1 is still in flight")
		pool.Release(first)
	})

	t.Run("abandoned pool are free at once", func(t *testing.T) {
		pool := mux.SequentialTags(1).NewPool()
		first := acquire(t, pool)
		pool.Abandon(first)
		for range 255 {
			pool.Release(acquire(t, pool))
		}
		assert.Equal(t, first, acquire(t, pool))
	})

	t.Run("runs out of pool", func(t *testing.T) {
		pool := mux.SequentialTags(1).NewPool()
		for range 256 {
			acquire(t, pool)
		}
		_, err := pool.Acquire()
		assert.ErrorIs(t, err, mux.ErrTooManyInFlight)
	})

	t.Run("invalid size", func(t *testing.T) {
		_, err := mux.SequentialTags(0).NewPool().Acquire()
		assert.Error(t, err)
	})
}

func TestRandomIDs(t *testing.T) {
	t.Run("pool have the given size", func(t *testing.T) {
		assert.Len(t, acquire(t, mux.RandomTags(6).NewPool()), 6)
	})

	t.Run("never hands out a reserved tag", func(t *testing.T) {
		pool := mux.RandomTags(1).NewPool()
		seen := map[string]bool{}
		for range 200 {
			tag, err := pool.Acquire()
			if errors.Is(err, mux.ErrTooManyInFlight) {
				continue
			}
			require.NoError(t, err)
			assert.False(t, seen[tag], "tag %x handed out twice", tag)
			seen[tag] = true
		}
	})

	t.Run("abandoned pool stay reserved until released", func(t *testing.T) {
		pool := mux.RandomTags(1).NewPool()
		abandoned := acquire(t, pool)
		pool.Abandon(abandoned)
		for range 5000 {
			tag, err := pool.Acquire()
			if err == nil {
				assert.NotEqual(t, abandoned, tag)
				pool.Release(tag)
			}
		}

		pool.Release(abandoned)
		found := false
		for range 5000 {
			tag, err := pool.Acquire()
			if err == nil {
				found = found || tag == abandoned
				pool.Release(tag)
			}
		}
		assert.True(t, found)
	})

	t.Run("invalid size", func(t *testing.T) {
		_, err := mux.RandomTags(0).NewPool().Acquire()
		assert.Error(t, err)
	})
}

type recordingIDs struct {
	mu       sync.Mutex
	next     int
	released []string
}

func (r *recordingIDs) Acquire() (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.next++
	return string(rune('a' + r.next - 1)), nil
}

func (r *recordingIDs) Release(tag string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.released = append(r.released, tag)
}

func (r *recordingIDs) Abandon(tag string) {
	panic("quarantine must not pass abandon through")
}

func (r *recordingIDs) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.released...)
}

func TestQuarantine(t *testing.T) {
	quarantined := func(d time.Duration) (mux.TagPool, *recordingIDs) {
		inner := &recordingIDs{}
		return mux.Quarantine(mux.TagPoolFactoryFunc(func() mux.TagPool { return inner }), d).NewPool(), inner
	}

	t.Run("releases abandoned pool after the duration", func(t *testing.T) {
		pool, inner := quarantined(50 * time.Millisecond)
		pool.Abandon(acquire(t, pool))

		assert.Empty(t, inner.all())
		require.Eventually(t, func() bool { return len(inner.all()) == 1 }, 5*time.Second, 5*time.Millisecond)
		assert.Equal(t, []string{"a"}, inner.all())
	})

	t.Run("a response ends the quarantine early, once", func(t *testing.T) {
		pool, inner := quarantined(50 * time.Millisecond)
		tag := acquire(t, pool)
		pool.Abandon(tag)
		pool.Release(tag)

		time.Sleep(100 * time.Millisecond)
		assert.Equal(t, []string{"a"}, inner.all())
	})

	t.Run("abandoning twice keeps one timer", func(t *testing.T) {
		pool, inner := quarantined(30 * time.Millisecond)
		tag := acquire(t, pool)
		pool.Abandon(tag)
		pool.Abandon(tag)

		time.Sleep(100 * time.Millisecond)
		assert.Equal(t, []string{"a"}, inner.all())
	})

	t.Run("releases are passed through", func(t *testing.T) {
		pool, inner := quarantined(time.Hour)
		pool.Release(acquire(t, pool))
		assert.Equal(t, []string{"a"}, inner.all())
	})

	t.Run("without a tag pool factory", func(t *testing.T) {
		_, err := mux.Quarantine(nil, time.Second).NewPool().Acquire()
		assert.Error(t, err)
	})
}

func TestAllocatorsAreSafeForConcurrentUse(t *testing.T) {
	for name, factory := range map[string]mux.TagPoolFactory{
		"sequential": mux.SequentialTags(4),
		"random":     mux.RandomTags(4),
		"quarantine": mux.Quarantine(mux.SequentialTags(4), time.Millisecond),
	} {
		t.Run(name, func(t *testing.T) {
			pool := factory.NewPool()
			var mu sync.Mutex
			inFlight := map[string]bool{}
			var wg sync.WaitGroup
			for range 16 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := range 500 {
						tag, err := pool.Acquire()
						if !assert.NoError(t, err) {
							return
						}
						mu.Lock()
						assert.False(t, inFlight[tag], "tag %x in flight twice", tag)
						inFlight[tag] = true
						mu.Unlock()

						mu.Lock()
						delete(inFlight, tag)
						mu.Unlock()
						if i%2 == 0 {
							pool.Release(tag)
						} else {
							pool.Abandon(tag)
						}
					}
				}()
			}
			wg.Wait()
		})
	}
}
