package mux

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/mniak/ondari/framing"
)

// Sequential returns a strategy that keeps one request in flight per
// channel. The peer needs no correlation support: each response is matched
// to the only outstanding request.
//
// Callers of [Requester.Send] wait their turn in arrival order; a caller
// whose context ends while waiting gets [ErrChannelBusy], which also matches
// [ErrNotSent], and the channel is not affected. The request is written and
// its response read within the caller's turn. Only if the context ends
// after writing may have started, or the channel fails, does the requester
// become broken and close the channel, since a late response would
// otherwise reach the next caller. A request refused by the framing with
// [framing.ErrRejected] fails with [ErrNotSent] and leaves the requester
// usable. Close returns the error of closing the channel.
//
// The responder handles one request at a time, in order, and ignores
// [Link.MaxInFlight].
func Sequential() Strategy {
	return sequential{}
}

type sequential struct{}

func (sequential) Requester(link Link) (Requester, error) {
	return &sequentialRequester{link: link}, nil
}

func (sequential) Responder(link Link) (Responder, error) {
	return sequentialResponder{link: link}, nil
}

type sequentialRequester struct {
	link Link
	turn fifoLock

	mu  sync.Mutex
	err error
}

func (r *sequentialRequester) Send(ctx context.Context, request []byte) ([]byte, error) {
	if err := r.turn.lock(ctx); err != nil {
		return nil, busy(err)
	}
	defer r.turn.unlock()

	if err := r.Err(); err != nil {
		return nil, NotSent(err)
	}
	if err := ctx.Err(); err != nil {
		return nil, NotSent(err)
	}

	var response []byte
	err := interruptible(ctx, r.link.Conn, bothDeadlines(r.link.Conn), func() error {
		if err := ctx.Err(); err != nil {
			return NotSent(err)
		}
		if err := r.link.Framer.WriteFrame(request); err != nil {
			return fmt.Errorf("mux: write request: %w", err)
		}
		var err error
		response, err = r.link.Framer.ReadFrame()
		if err != nil {
			return fmt.Errorf("mux: read response: %w", err)
		}
		return nil
	})
	if errors.Is(err, framing.ErrRejected) {
		return nil, NotSent(err)
	}
	if errors.Is(err, ErrNotSent) {
		return nil, err
	}
	if err != nil {
		return nil, NoResponse(r.fail(err))
	}
	return response, nil
}

func (r *sequentialRequester) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

func (r *sequentialRequester) fail(cause error) error {
	r.mu.Lock()
	if r.err != nil {
		err := r.err
		r.mu.Unlock()
		return err
	}
	r.err = fmt.Errorf("%w: %w", ErrBroken, cause)
	r.mu.Unlock()
	_ = r.link.Conn.Close()
	return cause
}

func (r *sequentialRequester) Close() error {
	r.mu.Lock()
	if r.err == nil {
		r.err = ErrClosed
	}
	r.mu.Unlock()
	return r.link.Conn.Close()
}

type sequentialResponder struct {
	link Link
}

func (r sequentialResponder) Serve(ctx context.Context, handler Handler) error {
	defer r.link.Conn.Close()
	for {
		request, err := r.link.Framer.ReadFrame()
		if err != nil {
			return serveError(ctx, err)
		}
		response, err := handler.Handle(ctx, request)
		if err != nil {
			return fmt.Errorf("mux: handler: %w", err)
		}
		if err := r.link.Framer.WriteFrame(response); err != nil {
			return serveError(ctx, fmt.Errorf("mux: write response: %w", err))
		}
	}
}
