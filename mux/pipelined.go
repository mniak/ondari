package mux

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/mniak/ondari/framing"
)

// ErrUnexpectedResponse is wrapped, with [ErrBroken], by the error of a
// [Pipelined] requester that read a response while no request was waiting
// for one.
var ErrUnexpectedResponse = errors.New("mux: response without a pending request")

// Pipelined returns a strategy that writes requests without waiting for
// earlier responses and matches responses to requests by order. The peer
// must answer in the order it received the requests.
//
// The requester keeps at most window requests in flight; zero or negative
// means no limit. A caller waits for a free slot, and then for its turn to
// write, until its context ends, and then gets [ErrQueued], which also
// matches [ErrNotSent]. Requests are written one at a time. When a
// caller gives up after its request was written, the requester keeps the
// channel and discards the late response when it arrives; the slot stays
// taken until then. A read error, a write error or an unexpected response
// breaks the requester, closes the channel and fails every waiting
// request with [ErrNoResponse]. Close always returns nil.
//
// The responder reads requests, runs the handler for each one in its own
// goroutine and writes the responses in the order the requests arrived.
// [Link.MaxInFlight] limits how many handlers run at once.
func Pipelined(window int) Strategy {
	return pipelined{window: window}
}

type pipelined struct {
	window int
}

func (s pipelined) Requester(link Link) (Requester, error) {
	r := &pipelinedRequester{link: link, writing: make(chan struct{}, 1)}
	if s.window > 0 {
		r.slots = make(chan struct{}, s.window)
	}
	go r.readLoop()
	return r, nil
}

func (s pipelined) Responder(link Link) (Responder, error) {
	return pipelinedResponder{link: link}, nil
}

type pipelinedCall struct {
	result chan result
}

type pipelinedRequester struct {
	link    Link
	writing chan struct{}
	slots   chan struct{}

	mu      sync.Mutex
	pending []*pipelinedCall
	err     error
}

func (r *pipelinedRequester) readLoop() {
	for {
		frame, err := r.link.Framer.ReadFrame()
		if err != nil {
			r.fail(fmt.Errorf("mux: read response: %w", err))
			return
		}
		r.mu.Lock()
		if len(r.pending) == 0 {
			r.mu.Unlock()
			r.fail(ErrUnexpectedResponse)
			return
		}
		call := r.pending[0]
		r.pending = r.pending[1:]
		r.mu.Unlock()

		r.release()
		call.result <- result{payload: frame}
	}
}

func (r *pipelinedRequester) acquire(ctx context.Context) error {
	if r.slots == nil {
		return nil
	}
	select {
	case r.slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *pipelinedRequester) release() {
	if r.slots == nil {
		return
	}
	select {
	case <-r.slots:
	default:
	}
}

func (r *pipelinedRequester) Send(ctx context.Context, request []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, NotSent(err)
	}
	if err := r.Err(); err != nil {
		return nil, NotSent(err)
	}
	if err := r.acquire(ctx); err != nil {
		return nil, queued(err)
	}
	call, err := r.send(ctx, request)
	if err != nil {
		r.release()
		return nil, err
	}
	select {
	case res := <-call.result:
		return res.payload, NoResponse(res.err)
	case <-ctx.Done():
		return nil, NoResponse(ctx.Err())
	}
}

func (r *pipelinedRequester) send(ctx context.Context, request []byte) (*pipelinedCall, error) {
	select {
	case r.writing <- struct{}{}:
	case <-ctx.Done():
		return nil, queued(ctx.Err())
	}
	defer func() { <-r.writing }()

	if err := ctx.Err(); err != nil {
		return nil, NotSent(err)
	}
	call := &pipelinedCall{result: make(chan result, 1)}
	r.mu.Lock()
	if r.err != nil {
		err := r.err
		r.mu.Unlock()
		return nil, NotSent(err)
	}
	r.pending = append(r.pending, call)
	r.mu.Unlock()

	err := interruptible(ctx, r.link.Conn, writeDeadline(r.link.Conn), func() error {
		return r.link.Framer.WriteFrame(request)
	})
	if err == nil {
		return call, nil
	}
	if errors.Is(err, framing.ErrRejected) {
		r.mu.Lock()
		if n := len(r.pending); n > 0 && r.pending[n-1] == call {
			r.pending = r.pending[:n-1]
		}
		r.mu.Unlock()
		return nil, NotSent(err)
	}
	wrapped := fmt.Errorf("mux: write request: %w", err)
	stored := r.fail(wrapped)
	if ctx.Err() != nil {
		return nil, NoResponse(wrapped)
	}
	return nil, NoResponse(stored)
}

func (r *pipelinedRequester) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

func (r *pipelinedRequester) fail(cause error) error {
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
	for _, call := range waiting {
		call.result <- result{err: stored}
	}
	return cause
}

func (r *pipelinedRequester) Close() error {
	r.fail(ErrClosed)
	return nil
}

type pipelinedResponder struct {
	link Link
}

func (r pipelinedResponder) Serve(ctx context.Context, handler Handler) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	queue := make(chan chan result, 1024)
	slots := r.link.limiter()
	writerDone := make(chan struct{})
	var wg sync.WaitGroup
	defer func() {
		cancel(context.Canceled)
		_ = r.link.Conn.Close()
		close(queue)
		<-writerDone
		wg.Wait()
	}()

	go func() {
		defer close(writerDone)
		for slot := range queue {
			var res result
			select {
			case res = <-slot:
			case <-ctx.Done():
				continue
			}
			if res.err != nil {
				cancel(res.err)
				_ = r.link.Conn.Close()
				continue
			}
			if ctx.Err() != nil {
				continue
			}
			if err := r.link.Framer.WriteFrame(res.payload); err != nil {
				cancel(fmt.Errorf("mux: write response: %w", err))
				_ = r.link.Conn.Close()
			}
		}
	}()

	for {
		request, err := r.link.Framer.ReadFrame()
		if err != nil {
			return serveError(ctx, err)
		}
		if !slots.acquire(ctx) {
			return serveError(ctx, nil)
		}
		slot := make(chan result, 1)
		select {
		case queue <- slot:
		case <-ctx.Done():
			slots.release()
			return serveError(ctx, err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer slots.release()
			response, err := handler.Handle(ctx, request)
			if err != nil {
				slot <- result{err: fmt.Errorf("mux: handler: %w", err)}
				return
			}
			slot <- result{payload: response}
		}()
	}
}
