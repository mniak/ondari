package mux

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/mniak/ondari/framing"
)

// Tagger decides where a tag is placed in a frame. A Tagger is
// shared by every link of the strategy that holds it, so it must be safe
// for concurrent use.
type Tagger interface {
	// Wrap returns the frame that carries tag and payload. An error makes
	// the request fail with [ErrNotSent] on the requester side, and stops
	// [Responder.Serve] on the responder side.
	Wrap(tag string, payload []byte) ([]byte, error)

	// Unwrap splits frame into its tag and payload. Frames that fail to
	// unwrap are logged to [Link.Logger] and dropped, on both sides.
	Unwrap(frame []byte) (tag string, payload []byte, err error)
}

// Tagged returns a strategy that correlates messages by a tag carried in
// each frame. The tagger places the tag, and pools creates one tag pool
// per requester. If either is nil, the strategy's Requester and Responder
// methods return an error, and Requester also fails if pools returns nil.
//
// The requester has no limit on requests in flight other than the
// pool's. Requests are written one at a time, and responses may
// arrive in any order. A response whose tag has no waiting request, for
// example the late response of a request that gave up, is logged and
// dropped. When a caller gives up after its request was written, the
// requester keeps the channel and abandons the tag with [TagPool.Abandon]. A
// request that was never written releases its tag. A read or write error
// breaks the requester, closes the channel and fails every waiting request
// with [ErrNoResponse]. Close always returns nil.
//
// The responder runs the handler for each request in its own goroutine and
// writes each response, wrapped with the tag of its request, as soon as it
// is ready. [Link.MaxInFlight] limits how many handlers run at once.
func Tagged(t Tagger, pools TagPoolFactory) Strategy {
	if t == nil {
		return invalid{fmt.Errorf("mux: tagged strategy without a tagger")}
	}
	if pools == nil {
		return invalid{fmt.Errorf("mux: tagged strategy without a tag pool factory")}
	}
	return tagged{tagger: t, pools: pools}
}

type tagged struct {
	tagger Tagger
	pools  TagPoolFactory
}

func (s tagged) Requester(link Link) (Requester, error) {
	pool := s.pools.NewPool()
	if pool == nil {
		return nil, fmt.Errorf("mux: tag pool factory returned nil")
	}
	r := &taggedRequester{
		link:    link,
		tagger:  s.tagger,
		pool:    pool,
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
	pool    TagPool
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
		tag, payload, err := r.tagger.Unwrap(frame)
		if err != nil {
			log.Warn("dropping response with unreadable tag", "error", err)
			continue
		}
		r.mu.Lock()
		ch, ok := r.pending[tag]
		delete(r.pending, tag)
		r.pool.Release(tag)
		r.mu.Unlock()
		if !ok {
			log.Debug("dropping response without a waiting request", "tag", tag)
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
	tag, err := r.pool.Acquire()
	if err != nil {
		if errors.Is(err, ErrTooManyInFlight) {
			return "", nil, err
		}
		return "", nil, fmt.Errorf("mux: acquire tag: %w", err)
	}
	if _, busy := r.pending[tag]; busy {
		return "", nil, ErrTagInUse
	}
	ch := make(chan result, 1)
	r.pending[tag] = ch
	return tag, ch, nil
}

func (r *taggedRequester) forget(tag string, ch chan result) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if current, ok := r.pending[tag]; ok && current == ch {
		delete(r.pending, tag)
		r.pool.Release(tag)
	}
}

func (r *taggedRequester) abandon(tag string, ch chan result) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if current, ok := r.pending[tag]; ok && current == ch {
		delete(r.pending, tag)
		r.pool.Abandon(tag)
	}
}

func (r *taggedRequester) Send(ctx context.Context, request []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, NotSent(err)
	}
	tag, ch, err := r.register()
	if err != nil {
		return nil, NotSent(err)
	}
	frame, err := r.tagger.Wrap(tag, request)
	if err != nil {
		r.forget(tag, ch)
		return nil, NotSent(err)
	}
	if err := r.write(ctx, frame); err != nil {
		if errors.Is(err, ErrNotSent) {
			r.forget(tag, ch)
		} else {
			r.abandon(tag, ch)
		}
		return nil, err
	}
	select {
	case res := <-ch:
		return res.payload, NoResponse(res.err)
	case <-ctx.Done():
		r.abandon(tag, ch)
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
		tag, payload, err := r.tagger.Unwrap(frame)
		if err != nil {
			log.Warn("dropping request with unreadable tag", "error", err)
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
			frame, err := r.tagger.Wrap(tag, response)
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
