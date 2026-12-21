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

func acquire(t *testing.T, ids mux.IDs) string {
	t.Helper()
	id, err := ids.Acquire()
	require.NoError(t, err)
	return id
}

func TestSequentialIDs(t *testing.T) {
	t.Run("big endian counter of the given size", func(t *testing.T) {
		ids := mux.SequentialIDs(4).NewIDs()
		assert.Equal(t, "\x00\x00\x00\x01", acquire(t, ids))
		assert.Equal(t, "\x00\x00\x00\x02", acquire(t, ids))
	})

	t.Run("every channel gets its own counter", func(t *testing.T) {
		factory := mux.SequentialIDs(2)
		a, b := factory.NewIDs(), factory.NewIDs()
		assert.Equal(t, "\x00\x01", acquire(t, a))
		assert.Equal(t, "\x00\x01", acquire(t, b))
	})

	t.Run("wraps around and skips ids still in flight", func(t *testing.T) {
		ids := mux.SequentialIDs(1).NewIDs()
		first := acquire(t, ids)
		for range 254 {
			ids.Release(acquire(t, ids))
		}
		assert.Equal(t, "\x00", acquire(t, ids))
		assert.Equal(t, "\x02", acquire(t, ids), "id 1 is still in flight")
		ids.Release(first)
	})

	t.Run("abandoned ids are free at once", func(t *testing.T) {
		ids := mux.SequentialIDs(1).NewIDs()
		first := acquire(t, ids)
		ids.Abandon(first)
		for range 255 {
			ids.Release(acquire(t, ids))
		}
		assert.Equal(t, first, acquire(t, ids))
	})

	t.Run("runs out of ids", func(t *testing.T) {
		ids := mux.SequentialIDs(1).NewIDs()
		for range 256 {
			acquire(t, ids)
		}
		_, err := ids.Acquire()
		assert.ErrorIs(t, err, mux.ErrTooManyInFlight)
	})

	t.Run("invalid size", func(t *testing.T) {
		_, err := mux.SequentialIDs(0).NewIDs().Acquire()
		assert.Error(t, err)
	})
}

func TestRandomIDs(t *testing.T) {
	t.Run("ids have the given size", func(t *testing.T) {
		assert.Len(t, acquire(t, mux.RandomIDs(6).NewIDs()), 6)
	})

	t.Run("never hands out a reserved id", func(t *testing.T) {
		ids := mux.RandomIDs(1).NewIDs()
		seen := map[string]bool{}
		for range 200 {
			id, err := ids.Acquire()
			if errors.Is(err, mux.ErrTooManyInFlight) {
				continue
			}
			require.NoError(t, err)
			assert.False(t, seen[id], "id %x handed out twice", id)
			seen[id] = true
		}
	})

	t.Run("abandoned ids stay reserved until released", func(t *testing.T) {
		ids := mux.RandomIDs(1).NewIDs()
		abandoned := acquire(t, ids)
		ids.Abandon(abandoned)
		for range 5000 {
			id, err := ids.Acquire()
			if err == nil {
				assert.NotEqual(t, abandoned, id)
				ids.Release(id)
			}
		}

		ids.Release(abandoned)
		found := false
		for range 5000 {
			id, err := ids.Acquire()
			if err == nil {
				found = found || id == abandoned
				ids.Release(id)
			}
		}
		assert.True(t, found)
	})

	t.Run("invalid size", func(t *testing.T) {
		_, err := mux.RandomIDs(0).NewIDs().Acquire()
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

func (r *recordingIDs) Release(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.released = append(r.released, id)
}

func (r *recordingIDs) Abandon(id string) {
	panic("quarantine must not pass abandon through")
}

func (r *recordingIDs) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.released...)
}

func TestQuarantine(t *testing.T) {
	quarantined := func(d time.Duration) (mux.IDs, *recordingIDs) {
		inner := &recordingIDs{}
		return mux.Quarantine(mux.IDFactoryFunc(func() mux.IDs { return inner }), d).NewIDs(), inner
	}

	t.Run("releases abandoned ids after the duration", func(t *testing.T) {
		ids, inner := quarantined(50 * time.Millisecond)
		ids.Abandon(acquire(t, ids))

		assert.Empty(t, inner.all())
		require.Eventually(t, func() bool { return len(inner.all()) == 1 }, 5*time.Second, 5*time.Millisecond)
		assert.Equal(t, []string{"a"}, inner.all())
	})

	t.Run("a response ends the quarantine early, once", func(t *testing.T) {
		ids, inner := quarantined(50 * time.Millisecond)
		id := acquire(t, ids)
		ids.Abandon(id)
		ids.Release(id)

		time.Sleep(100 * time.Millisecond)
		assert.Equal(t, []string{"a"}, inner.all())
	})

	t.Run("abandoning twice keeps one timer", func(t *testing.T) {
		ids, inner := quarantined(30 * time.Millisecond)
		id := acquire(t, ids)
		ids.Abandon(id)
		ids.Abandon(id)

		time.Sleep(100 * time.Millisecond)
		assert.Equal(t, []string{"a"}, inner.all())
	})

	t.Run("releases are passed through", func(t *testing.T) {
		ids, inner := quarantined(time.Hour)
		ids.Release(acquire(t, ids))
		assert.Equal(t, []string{"a"}, inner.all())
	})

	t.Run("without an allocator", func(t *testing.T) {
		_, err := mux.Quarantine(nil, time.Second).NewIDs().Acquire()
		assert.Error(t, err)
	})
}

func TestAllocatorsAreSafeForConcurrentUse(t *testing.T) {
	for name, factory := range map[string]mux.IDFactory{
		"sequential": mux.SequentialIDs(4),
		"random":     mux.RandomIDs(4),
		"quarantine": mux.Quarantine(mux.SequentialIDs(4), time.Millisecond),
	} {
		t.Run(name, func(t *testing.T) {
			ids := factory.NewIDs()
			var mu sync.Mutex
			inFlight := map[string]bool{}
			var wg sync.WaitGroup
			for range 16 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := range 500 {
						id, err := ids.Acquire()
						if !assert.NoError(t, err) {
							return
						}
						mu.Lock()
						assert.False(t, inFlight[id], "id %x in flight twice", id)
						inFlight[id] = true
						mu.Unlock()

						mu.Lock()
						delete(inFlight, id)
						mu.Unlock()
						if i%2 == 0 {
							ids.Release(id)
						} else {
							ids.Abandon(id)
						}
					}
				}()
			}
			wg.Wait()
		})
	}
}
