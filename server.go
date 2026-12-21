package ondari

import (
	"context"
	"errors"
	"io"
	"runtime/debug"

	"github.com/mniak/ondari/mux"
)

func ServeConn(ctx context.Context, channel io.ReadWriteCloser, handler Handler, opts ...ServeOption) error {
	if channel == nil {
		return errors.New("ondari: nil channel")
	}
	s := newServeSettings(opts)
	if handler == nil {
		channel.Close()
		return errors.New("ondari: nil handler")
	}
	if s.framing == nil || s.mux == nil {
		channel.Close()
		return errors.New("ondari: framing and mux must not be nil")
	}
	responder, err := s.mux.Responder(s.link(channel))
	if err != nil {
		channel.Close()
		return err
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { _ = channel.Close() })
	defer stop()

	return s.serve(ctx, responder, channel, s.wrap(handler))
}

func (s *serveSettings) serve(ctx context.Context, responder mux.Responder, channel io.Closer, handler Handler) error {
	watch := watchIdle(s.idle, channel, func() {
		s.log().Debug("closing idle channel", "after", s.idle)
	})
	defer watch.stop()

	err := responder.Serve(ctx, watch.guard(handler))
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if watch.idle() {
		return ErrIdle
	}
	return err
}

var ErrHandlerPanicked = errors.New("ondari: handler panicked")

func (s *serveSettings) call(h Handler, ctx context.Context, request []byte) (response []byte, err error) {
	defer func() {
		if p := recover(); p != nil {
			s.log().Error("handler panicked", "panic", p, "stack", string(debug.Stack()))
			response, err = nil, ErrHandlerPanicked
		}
	}()
	return h(ctx, request)
}

func (s *serveSettings) wrap(h Handler) Handler {
	chained := Chain(h, s.middleware...)
	return func(ctx context.Context, request []byte) ([]byte, error) {
		response, err := s.call(chained, ctx, request)
		if err == nil {
			return response, nil
		}
		if s.errorResponder != nil {
			return s.errorResponder(ctx, request, err), nil
		}
		s.log().Error("handler failed", "error", err)
		return nil, err
	}
}
