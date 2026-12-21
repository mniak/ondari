package ondari

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

type Middleware func(next Handler) Handler

func Chain(h Handler, mws ...Middleware) Handler {
	for i := len(mws) - 1; i >= 0; i-- {
		if mws[i] != nil {
			h = mws[i](h)
		}
	}
	return h
}

func WithMiddleware(mws ...Middleware) Option {
	return sharedOption(func(s *settings) { s.middleware = append(s.middleware, mws...) })
}

type Doer interface {
	Do(ctx context.Context, request []byte) ([]byte, error)
}

var ErrNoUpstream = errors.New("ondari: nothing to forward to")

func Forward(to Doer) Handler {
	return func(ctx context.Context, request []byte) ([]byte, error) {
		if to == nil {
			return nil, ErrNoUpstream
		}
		return to.Do(ctx, request)
	}
}

func Timeout(d time.Duration) Middleware {
	return func(next Handler) Handler {
		if d <= 0 {
			return next
		}
		return func(ctx context.Context, request []byte) ([]byte, error) {
			ctx, cancel := context.WithTimeout(ctx, d)
			defer cancel()
			return next(ctx, request)
		}
	}
}

func Log(logger *slog.Logger, level slog.Level) Middleware {
	return func(next Handler) Handler {
		if logger == nil {
			return next
		}
		return func(ctx context.Context, request []byte) ([]byte, error) {
			start := time.Now()
			response, err := next(ctx, request)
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
		}
	}
}
