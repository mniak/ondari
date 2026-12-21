package mux

import (
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"
)

var ErrIDInUse = errors.New("mux: id allocator returned an id already in use")

type IDs interface {
	Acquire() (string, error)
	Release(id string)
	Abandon(id string)
}

type IDFactory func() IDs

const idAttempts = 16

func SequentialIDs(size int) IDFactory {
	return func() IDs {
		return &sequentialIDs{size: size, inFlight: make(map[string]struct{})}
	}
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

func RandomIDs(size int) IDFactory {
	return func() IDs {
		return &randomIDs{size: size, reserved: make(map[string]struct{})}
	}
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

func Quarantine(ids IDFactory, d time.Duration) IDFactory {
	return func() IDs {
		var inner IDs
		if ids != nil {
			inner = ids()
		}
		return &quarantine{inner: inner, d: d, timers: make(map[string]*time.Timer)}
	}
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
