package mux

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/mniak/ondari/framing"
)

// Tagger decides where a correlation id is placed in a frame. A Tagger is
// shared by every link of the strategy that holds it, so it must be safe
// for concurrent use.
type Tagger interface {
	// Wrap returns the frame that carries id and payload. An error makes
	// the request fail with [ErrNotSent] on the requester side, and stops
	// [Responder.Serve] on the responder side.
	Wrap(id string, payload []byte) ([]byte, error)

	// Unwrap splits frame into its id and payload. Frames that fail to
	// unwrap are logged to [Link.Logger] and dropped, on both sides.
	Unwrap(frame []byte) (id string, payload []byte, err error)
}

// Tagged returns a strategy that correlates messages by an id carried in
// each frame. The tagger places the id, and ids creates one allocator per
// requester. If either is nil, the strategy's Requester and Responder
// methods return an error, and Requester also fails if ids returns nil.
//
// The requester has no limit on requests in flight other than the
// allocator's. Requests are written one at a time, and responses may
// arrive in any order. A response whose id has no waiting request, for
// example the late response of a request that gave up, is logged and
// dropped. When a caller gives up after its request was written, the
// requester keeps the channel and abandons the id with [IDs.Abandon]. A
// request that was never written releases its id. A read or write error
// breaks the requester, closes the channel and fails every waiting request
// with [ErrNoResponse]. Close always returns nil.
//
// The responder runs the handler for each request in its own goroutine and
// writes each response, wrapped with the id of its request, as soon as it
// is ready. [Link.MaxInFlight] limits how many handlers run at once.
func Tagged(t Tagger, ids IDFactory) Strategy {
	if t == nil {
		return invalid{fmt.Errorf("mux: tagged strategy without a tagger")}
	}
	if ids == nil {
		return invalid{fmt.Errorf("mux: tagged strategy without an id allocator")}
	}
	return tagged{tagger: t, ids: ids}
}

type tagged struct {
	tagger Tagger
	ids    IDFactory
}

func (s tagged) Requester(link Link) (Requester, error) {
	ids := s.ids.NewIDs()
	if ids == nil {
		return nil, fmt.Errorf("mux: id allocator factory returned nil")
	}
	r := &taggedRequester{
		link:    link,
		tagger:  s.tagger,
		ids:     ids,
		writing: make(chan struct{}, 1),
		pending: make(map[string]chan result),
	}
	go r.readLoop()
	return r, nil
}

func (s tagged) Responder(link Link) (Responder, error) {
	return taggedResponder{link: link, tagger: s.tagger}, nil
}

type result struct {
	payload []byte
	err     error
}

type taggedRequester struct {
	link    Link
	tagger  Tagger
	ids     IDs
	writing chan struct{}

	mu      sync.Mutex
	pending map[string]chan result
	err     error
}

func (r *taggedRequester) readLoop() {
	log := r.link.logger()
	for {
		frame, err := r.link.Framer.ReadFrame()
		if err != nil {
			r.fail(fmt.Errorf("mux: read response: %w", err))
			return
		}
		id, payload, err := r.tagger.Unwrap(frame)
		if err != nil {
			log.Warn("dropping response with unreadable correlation id", "error", err)
			continue
		}
		r.mu.Lock()
		ch, ok := r.pending[id]
		delete(r.pending, id)
		r.ids.Release(id)
		r.mu.Unlock()
		if !ok {
			log.Debug("dropping response without a waiting request", "id", id)
			continue
		}
		ch <- result{payload: payload}
	}
}

func (r *taggedRequester) register() (string, chan result, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return "", nil, r.err
	}
	id, err := r.ids.Acquire()
	if err != nil {
		if errors.Is(err, ErrTooManyInFlight) {
			return "", nil, err
		}
		return "", nil, fmt.Errorf("mux: new correlation id: %w", err)
	}
	if _, busy := r.pending[id]; busy {
		return "", nil, ErrIDInUse
	}
	ch := make(chan result, 1)
	r.pending[id] = ch
	return id, ch, nil
}

func (r *taggedRequester) forget(id string, ch chan result) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if current, ok := r.pending[id]; ok && current == ch {
		delete(r.pending, id)
		r.ids.Release(id)
	}
}

func (r *taggedRequester) abandon(id string, ch chan result) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if current, ok := r.pending[id]; ok && current == ch {
		delete(r.pending, id)
		r.ids.Abandon(id)
	}
}

func (r *taggedRequester) Do(ctx context.Context, request []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, NotSent(err)
	}
	id, ch, err := r.register()
	if err != nil {
		return nil, NotSent(err)
	}
	frame, err := r.tagger.Wrap(id, request)
	if err != nil {
		r.forget(id, ch)
		return nil, NotSent(err)
	}
	if err := r.write(ctx, frame); err != nil {
		if errors.Is(err, ErrNotSent) {
			r.forget(id, ch)
		} else {
			r.abandon(id, ch)
		}
		return nil, err
	}
	select {
	case res := <-ch:
		return res.payload, NoResponse(res.err)
	case <-ctx.Done():
		r.abandon(id, ch)
		return nil, NoResponse(ctx.Err())
	}
}

func (r *taggedRequester) write(ctx context.Context, frame []byte) error {
	select {
	case r.writing <- struct{}{}:
	case <-ctx.Done():
		return NotSent(ctx.Err())
	}
	defer func() { <-r.writing }()

	if err := ctx.Err(); err != nil {
		return NotSent(err)
	}
	if err := r.Err(); err != nil {
		return NotSent(err)
	}
	err := interruptible(ctx, r.link.Conn, writeDeadline(r.link.Conn), func() error {
		return r.link.Framer.WriteFrame(frame)
	})
	if errors.Is(err, framing.ErrRejected) {
		return NotSent(err)
	}
	if err != nil {
		wrapped := fmt.Errorf("mux: write request: %w", err)
		stored := r.fail(wrapped)
		if ctx.Err() != nil {
			return NoResponse(wrapped)
		}
		return NoResponse(stored)
	}
	return nil
}

func (r *taggedRequester) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

func (r *taggedRequester) fail(cause error) error {
	r.mu.Lock()
	if r.err != nil {
		err := r.err
		r.mu.Unlock()
		return err
	}
	stored := cause
	if cause != ErrClosed {
		stored = fmt.Errorf("%w: %w", ErrBroken, cause)
	}
	r.err = stored
	waiting := r.pending
	r.pending = nil
	r.mu.Unlock()

	_ = r.link.Conn.Close()
	for _, ch := range waiting {
		ch <- result{err: stored}
	}
	return cause
}

func (r *taggedRequester) Close() error {
	r.fail(ErrClosed)
	return nil
}

type taggedResponder struct {
	link   Link
	tagger Tagger
}

func (r taggedResponder) Serve(ctx context.Context, handler Handler) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	var (
		wg      sync.WaitGroup
		writing sync.Mutex
	)
	defer wg.Wait()
	defer r.link.Conn.Close()
	defer cancel(context.Canceled)

	log := r.link.logger()
	slots := r.link.limiter()
	abort := func(err error) {
		cancel(err)
		_ = r.link.Conn.Close()
	}

	for {
		frame, err := r.link.Framer.ReadFrame()
		if err != nil {
			return serveError(ctx, err)
		}
		id, payload, err := r.tagger.Unwrap(frame)
		if err != nil {
			log.Warn("dropping request with unreadable correlation id", "error", err)
			continue
		}
		if !slots.acquire(ctx) {
			return serveError(ctx, nil)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer slots.release()
			response, err := handler.Handle(ctx, payload)
			if err != nil {
				abort(fmt.Errorf("mux: handler: %w", err))
				return
			}
			frame, err := r.tagger.Wrap(id, response)
			if err != nil {
				abort(fmt.Errorf("mux: wrap response: %w", err))
				return
			}
			writing.Lock()
			defer writing.Unlock()
			if err := r.link.Framer.WriteFrame(frame); err != nil {
				abort(fmt.Errorf("mux: write response: %w", err))
			}
		}()
	}
}
