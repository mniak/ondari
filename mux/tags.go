package mux

import (
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrTagInUse is returned by tagged requesters, wrapped with [ErrNotSent],
// when the [TagPool] hands out a tag that belongs to a request still
// waiting for its response.
var ErrTagInUse = errors.New("mux: tag pool returned a tag already in use")

// TagPool hands out the tags of one tagged requester and takes them back.
// One pool serves every request of its requester, so implementations must be safe
// for concurrent use.
type TagPool interface {
	// Acquire returns a tag that is not in use. It returns
	// [ErrTooManyInFlight] when no tag is free; the requester reports any
	// error as [ErrNotSent].
	Acquire() (string, error)

	// Release makes tag available again. It is called when the response
	// to tag arrives, when the request was never written, and when a late
	// response arrives for an abandoned tag.
	Release(tag string)

	// Abandon is called when the request using tag gave up after it may
	// have been written, so a late response may still arrive. The
	// pool decides when tag can be used again. If the late response
	// arrives, Release follows.
	Abandon(tag string)
}

// TagPoolFactory creates fresh tag pools. A tagged strategy calls NewPool
// once per requester; responders do not need tags of their own.
type TagPoolFactory interface {
	NewPool() TagPool
}

// TagPoolFactoryFunc is a function that implements [TagPoolFactory].
type TagPoolFactoryFunc func() TagPool

// NewPool calls f().
func (f TagPoolFactoryFunc) NewPool() TagPool { return f() }

const tagAttempts = 16

// SequentialTags returns a tag pool factory whose pools hand out the values of
// a counter, encoded as size bytes in big-endian order. The counter starts
// at 1 and wraps around, skipping tags still in use; after 16 busy tags in a
// row, Acquire returns [ErrTooManyInFlight]. Abandon releases the tag at
// once, since the counter only reaches it again after a full cycle.
// Acquire fails if size is less than 1. The pools are safe for
// concurrent use.
func SequentialTags(size int) TagPoolFactory {
	return TagPoolFactoryFunc(func() TagPool {
		return &sequentialTags{size: size, inFlight: make(map[string]struct{})}
	})
}

type sequentialTags struct {
	size int

	mu       sync.Mutex
	counter  uint64
	inFlight map[string]struct{}
}

func (s *sequentialTags) Acquire() (string, error) {
	if s.size < 1 {
		return "", fmt.Errorf("mux: tag size must be positive, got %d", s.size)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for range tagAttempts {
		s.counter++
		tag := make([]byte, s.size)
		n := s.counter
		for i := len(tag) - 1; i >= 0; i-- {
			tag[i] = byte(n)
			n >>= 8
		}
		if _, busy := s.inFlight[string(tag)]; !busy {
			s.inFlight[string(tag)] = struct{}{}
			return string(tag), nil
		}
	}
	return "", ErrTooManyInFlight
}

func (s *sequentialTags) Release(tag string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.inFlight, tag)
}

func (s *sequentialTags) Abandon(tag string) {
	s.Release(tag)
}

// RandomTags returns a tag pool factory whose pools hand out tags of size
// random bytes read from crypto/rand. Tags in use are never handed out twice; after 16
// draws that are all in use, Acquire returns [ErrTooManyInFlight]. Abandon
// keeps the tag reserved until Release is called for it, that is until its
// late response arrives, since a random draw could repeat it at any time.
// Acquire fails if size is less than 1 or if reading random bytes fails.
// The pools are safe for concurrent use.
func RandomTags(size int) TagPoolFactory {
	return TagPoolFactoryFunc(func() TagPool {
		return &randomTags{size: size, reserved: make(map[string]struct{})}
	})
}

type randomTags struct {
	size int

	mu       sync.Mutex
	reserved map[string]struct{}
}

func (r *randomTags) Acquire() (string, error) {
	if r.size < 1 {
		return "", fmt.Errorf("mux: tag size must be positive, got %d", r.size)
	}
	tag := make([]byte, r.size)
	r.mu.Lock()
	defer r.mu.Unlock()
	for range tagAttempts {
		if _, err := rand.Read(tag); err != nil {
			return "", err
		}
		if _, busy := r.reserved[string(tag)]; !busy {
			r.reserved[string(tag)] = struct{}{}
			return string(tag), nil
		}
	}
	return "", ErrTooManyInFlight
}

func (r *randomTags) Release(tag string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.reserved, tag)
}

func (r *randomTags) Abandon(string) {}

// Quarantine returns a tag pool factory whose pools each wrap a pool
// created by pools. Acquire is passed through. Abandon does not reach the wrapped
// pool; instead the tag is released to it after d, or earlier if
// Release is called because the late response arrived. Abandoning a tag
// already in quarantine does not restart its timer. If pools is nil, Acquire
// returns an error. The pools are safe for concurrent use if the
// wrapped ones are.
func Quarantine(pools TagPoolFactory, d time.Duration) TagPoolFactory {
	return TagPoolFactoryFunc(func() TagPool {
		var inner TagPool
		if pools != nil {
			inner = pools.NewPool()
		}
		return &quarantine{inner: inner, d: d, timers: make(map[string]*time.Timer)}
	})
}

type quarantine struct {
	inner TagPool
	d     time.Duration

	mu     sync.Mutex
	timers map[string]*time.Timer
}

func (q *quarantine) Acquire() (string, error) {
	if q.inner == nil {
		return "", errors.New("mux: quarantine without a tag pool factory")
	}
	return q.inner.Acquire()
}

func (q *quarantine) Release(tag string) {
	q.mu.Lock()
	if timer, ok := q.timers[tag]; ok {
		timer.Stop()
		delete(q.timers, tag)
	}
	q.mu.Unlock()
	if q.inner != nil {
		q.inner.Release(tag)
	}
}

func (q *quarantine) Abandon(tag string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, ok := q.timers[tag]; ok {
		return
	}
	var timer *time.Timer
	timer = time.AfterFunc(q.d, func() {
		q.mu.Lock()
		current, ok := q.timers[tag]
		if ok && current == timer {
			delete(q.timers, tag)
		}
		q.mu.Unlock()
		if ok && current == timer {
			q.inner.Release(tag)
		}
	})
	q.timers[tag] = timer
}
