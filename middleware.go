package ondari

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

// Middleware wraps a [Handler] with extra behavior. The same middleware works
// on clients and servers. See [WithMiddleware] and [Chain].
type Middleware interface {
	Wrap(next Handler) Handler
}

// MiddlewareFunc is a function that implements [Middleware].
type MiddlewareFunc func(next Handler) Handler

// Wrap calls f(next).
func (f MiddlewareFunc) Wrap(next Handler) Handler { return f(next) }

// Chain wraps h with mws so that the first middleware is the outermost. Nil
// middleware is skipped, and with no middleware Chain returns h.
func Chain(h Handler, mws ...Middleware) Handler {
	for i := len(mws) - 1; i >= 0; i-- {
		if mws[i] != nil {
			h = mws[i].Wrap(h)
		}
	}
	return h
}

// WithMiddleware adds middleware around every request; repeated uses add up,
// and the first middleware is the outermost.
//
// On a client, it wraps [Client.Send], outside [WithRequestTimeout]. On a server,
// it wraps the handler inside the panic recovery and before the
// [ErrorResponder], so it sees handler errors.
func WithMiddleware(mws ...Middleware) Option {
	return sharedOption(func(s *settings) { s.middleware = append(s.middleware, mws...) })
}

// Sender sends a request and returns its response. [*Client] implements it.
type Sender interface {
	Send(ctx context.Context, request []byte) ([]byte, error)
}

// ErrNoUpstream is returned by a handler from [Forward] when given a nil
// [Sender].
var ErrNoUpstream = errors.New("ondari: nothing to forward to")

// Forward returns a [Handler] that passes every request to to and returns its
// response and error, with the context of the request. If to is nil, the
// handler returns [ErrNoUpstream].
func Forward(to Sender) Handler {
	return HandlerFunc(func(ctx context.Context, request []byte) ([]byte, error) {
		if to == nil {
			return nil, ErrNoUpstream
		}
		return to.Send(ctx, request)
	})
}

// Timeout returns middleware that limits each request to d, in addition to
// the deadline of its context. Zero or a negative d leaves the handler
// unchanged.
func Timeout(d time.Duration) Middleware {
	return MiddlewareFunc(func(next Handler) Handler {
		if d <= 0 {
			return next
		}
		return HandlerFunc(func(ctx context.Context, request []byte) ([]byte, error) {
			ctx, cancel := context.WithTimeout(ctx, d)
			defer cancel()
			return next.Handle(ctx, request)
		})
	})
}

// Log returns middleware that logs every request at level with its request
// and response sizes and duration, never contents. Failed requests are logged
// with their error at level or [slog.LevelWarn], whichever is higher. A nil
// logger leaves the handler unchanged.
func Log(logger *slog.Logger, level slog.Level) Middleware {
	return MiddlewareFunc(func(next Handler) Handler {
		if logger == nil {
			return next
		}
		return HandlerFunc(func(ctx context.Context, request []byte) ([]byte, error) {
			start := time.Now()
			response, err := next.Handle(ctx, request)
			attrs := []slog.Attr{
				slog.Int("request_bytes", len(request)),
				slog.Int("response_bytes", len(response)),
				slog.Duration("duration", time.Since(start)),
			}
			if err != nil {
				attrs = append(attrs, slog.String("error", err.Error()))
				logger.LogAttrs(ctx, max(level, slog.LevelWarn), "request failed", attrs...)
				return response, err
			}
			logger.LogAttrs(ctx, level, "request done", attrs...)
			return response, nil
		})
	})
}
