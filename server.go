package ondari

import (
	"context"
	"errors"
	"io"
	"runtime/debug"

	"github.com/mniak/ondari/mux"
)

// ServeConn answers requests read from channel with handler until the channel
// breaks or ctx ends, and closes channel before returning. Handlers may run
// concurrently, depending on the mux strategy.
//
// When the handler fails or panics, the [ErrorResponder] from
// [WithErrorResponder] answers instead; without one, the error is logged and
// ends the channel and ServeConn returns it. Panics are recovered and reported
// as [ErrHandlerPanicked].
//
// ServeConn returns the error of ctx when ctx ended, [ErrIdle] when the channel
// was closed by [WithIdleTimeout], and otherwise the error that ended the
// channel. It fails at once if channel or handler is nil, if [WithFraming] or
// [WithMux] were given nil, or if the mux strategy refuses the channel.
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

// ErrHandlerPanicked replaces the error of a handler that panicked. It does
// not carry the panic value, so replying with its text leaks nothing; the
// value and stack trace go to the logger from [WithLogger].
var ErrHandlerPanicked = errors.New("ondari: handler panicked")

func (s *serveSettings) call(h Handler, ctx context.Context, request []byte) (response []byte, err error) {
	defer func() {
		if p := recover(); p != nil {
			s.log().Error("handler panicked", "panic", p, "stack", string(debug.Stack()))
			response, err = nil, ErrHandlerPanicked
		}
	}()
	return h.Handle(ctx, request)
}

func (s *serveSettings) wrap(h Handler) Handler {
	chained := Chain(h, s.middleware...)
	return HandlerFunc(func(ctx context.Context, request []byte) ([]byte, error) {
		response, err := s.call(chained, ctx, request)
		if err == nil {
			return response, nil
		}
		if s.errorResponder != nil {
			return s.errorResponder.RespondError(ctx, request, err), nil
		}
		s.log().Error("handler failed", "error", err)
		return nil, err
	})
}
