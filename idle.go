package ondari

import (
	"context"
	"io"
	"sync"
	"time"
)

type idleWatch struct {
	d        time.Duration
	closer   io.Closer
	onExpire func()

	mu       sync.Mutex
	timer    *time.Timer
	busy     int
	gen      int
	expired  bool
	timedOut bool
}

func watchIdle(d time.Duration, closer io.Closer, onExpire func()) *idleWatch {
	if d <= 0 {
		return nil
	}
	w := &idleWatch{d: d, closer: closer, onExpire: onExpire}
	w.mu.Lock()
	w.arm()
	w.mu.Unlock()
	return w
}

func (w *idleWatch) arm() {
	w.gen++
	gen := w.gen
	w.timer = time.AfterFunc(w.d, func() { w.fire(gen) })
}

func (w *idleWatch) fire(gen int) {
	w.mu.Lock()
	if gen != w.gen || w.busy > 0 || w.expired {
		w.mu.Unlock()
		return
	}
	w.expired = true
	w.timedOut = true
	w.mu.Unlock()
	if w.onExpire != nil {
		w.onExpire()
	}
	_ = w.closer.Close()
}

func (w *idleWatch) begin() bool {
	if w == nil {
		return true
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.expired {
		return false
	}
	w.busy++
	w.gen++
	w.timer.Stop()
	return true
}

func (w *idleWatch) end() {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.busy--
	if w.busy == 0 && !w.expired {
		w.arm()
	}
}

func (w *idleWatch) idle() bool {
	if w == nil {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.timedOut
}

func (w *idleWatch) guard(h Handler) Handler {
	if w == nil {
		return h
	}
	return HandlerFunc(func(ctx context.Context, request []byte) ([]byte, error) {
		if !w.begin() {
			return nil, ErrIdle
		}
		defer w.end()
		return h.Handle(ctx, request)
	})
}

func (w *idleWatch) stop() {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.gen++
	w.expired = true
	w.timer.Stop()
}
