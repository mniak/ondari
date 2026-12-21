package mux

import (
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrIDInUse is returned by tagged requesters, wrapped with [ErrNotSent],
// when the [IDs] allocator hands out an id that belongs to a request still
// waiting for its response.
var ErrIDInUse = errors.New("mux: id allocator returned an id already in use")

// IDs allocates the correlation ids of one tagged requester. One allocator
// serves every request of its requester, so implementations must be safe
// for concurrent use.
type IDs interface {
	// Acquire returns an id that is not in use. It returns
	// [ErrTooManyInFlight] when no id is free; the requester reports any
	// error as [ErrNotSent].
	Acquire() (string, error)

	// Release makes id available again. It is called when the response
	// to id arrives, when the request was never written, and when a late
	// response arrives for an abandoned id.
	Release(id string)

	// Abandon is called when the request using id gave up after it may
	// have been written, so a late response may still arrive. The
	// allocator decides when id can be used again. If the late response
	// arrives, Release follows.
	Abandon(id string)
}

// IDFactory creates fresh [IDs] allocators. A tagged strategy calls NewIDs
// once per requester; responders do not allocate ids.
type IDFactory interface {
	NewIDs() IDs
}

// IDFactoryFunc is a function that implements [IDFactory].
type IDFactoryFunc func() IDs

// NewIDs calls f().
func (f IDFactoryFunc) NewIDs() IDs { return f() }

const idAttempts = 16

// SequentialIDs returns a factory of allocators that hand out the values of
// a counter, encoded as size bytes in big-endian order. The counter starts
// at 1 and wraps around, skipping ids still in use; after 16 busy ids in a
// row, Acquire returns [ErrTooManyInFlight]. Abandon releases the id at
// once, since the counter only reaches it again after a full cycle.
// Acquire fails if size is less than 1. The allocators are safe for
// concurrent use.
func SequentialIDs(size int) IDFactory {
	return IDFactoryFunc(func() IDs {
		return &sequentialIDs{size: size, inFlight: make(map[string]struct{})}
	})
}

type sequentialIDs struct {
	size int

	mu       sync.Mutex
	counter  uint64
	inFlight map[string]struct{}
}

func (s *sequentialIDs) Acquire() (string, error) {
	if s.size < 1 {
		return "", fmt.Errorf("mux: id size must be positive, got %d", s.size)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for range idAttempts {
		s.counter++
		id := make([]byte, s.size)
		n := s.counter
		for i := len(id) - 1; i >= 0; i-- {
			id[i] = byte(n)
			n >>= 8
		}
		if _, busy := s.inFlight[string(id)]; !busy {
			s.inFlight[string(id)] = struct{}{}
			return string(id), nil
		}
	}
	return "", ErrTooManyInFlight
}

func (s *sequentialIDs) Release(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.inFlight, id)
}

func (s *sequentialIDs) Abandon(id string) {
	s.Release(id)
}

// RandomIDs returns a factory of allocators that hand out size random bytes
// read from crypto/rand. Ids in use are never handed out twice; after 16
// draws that are all in use, Acquire returns [ErrTooManyInFlight]. Abandon
// keeps the id reserved until Release is called for it, that is until its
// late response arrives, since a random draw could repeat it at any time.
// Acquire fails if size is less than 1 or if reading random bytes fails.
// The allocators are safe for concurrent use.
func RandomIDs(size int) IDFactory {
	return IDFactoryFunc(func() IDs {
		return &randomIDs{size: size, reserved: make(map[string]struct{})}
	})
}

type randomIDs struct {
	size int

	mu       sync.Mutex
	reserved map[string]struct{}
}

func (r *randomIDs) Acquire() (string, error) {
	if r.size < 1 {
		return "", fmt.Errorf("mux: id size must be positive, got %d", r.size)
	}
	id := make([]byte, r.size)
	r.mu.Lock()
	defer r.mu.Unlock()
	for range idAttempts {
		if _, err := rand.Read(id); err != nil {
			return "", err
		}
		if _, busy := r.reserved[string(id)]; !busy {
			r.reserved[string(id)] = struct{}{}
			return string(id), nil
		}
	}
	return "", ErrTooManyInFlight
}

func (r *randomIDs) Release(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.reserved, id)
}

func (r *randomIDs) Abandon(string) {}

// Quarantine returns a factory of allocators that wrap the allocators of
// ids. Acquire is passed through. Abandon does not reach the wrapped
// allocator; instead the id is released to it after d, or earlier if
// Release is called because the late response arrived. Abandoning an id
// already in quarantine does not restart its timer. If ids is nil, Acquire
// returns an error. The allocators are safe for concurrent use if the
// wrapped ones are.
func Quarantine(ids IDFactory, d time.Duration) IDFactory {
	return IDFactoryFunc(func() IDs {
		var inner IDs
		if ids != nil {
			inner = ids.NewIDs()
		}
		return &quarantine{inner: inner, d: d, timers: make(map[string]*time.Timer)}
	})
}

type quarantine struct {
	inner IDs
	d     time.Duration

	mu     sync.Mutex
	timers map[string]*time.Timer
}

func (q *quarantine) Acquire() (string, error) {
	if q.inner == nil {
		return "", errors.New("mux: quarantine without an id allocator")
	}
	return q.inner.Acquire()
}

func (q *quarantine) Release(id string) {
	q.mu.Lock()
	if timer, ok := q.timers[id]; ok {
		timer.Stop()
		delete(q.timers, id)
	}
	q.mu.Unlock()
	if q.inner != nil {
		q.inner.Release(id)
	}
}

func (q *quarantine) Abandon(id string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, ok := q.timers[id]; ok {
		return
	}
	var timer *time.Timer
	timer = time.AfterFunc(q.d, func() {
		q.mu.Lock()
		current, ok := q.timers[id]
		if ok && current == timer {
			delete(q.timers, id)
		}
		q.mu.Unlock()
		if ok && current == timer {
			q.inner.Release(id)
		}
	})
	q.timers[id] = timer
}
