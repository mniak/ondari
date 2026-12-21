package mux

import (
	"context"
	"errors"
	"io"
	"log/slog"

	"github.com/mniak/ondari/framing"
)

var (
	ErrClosed          = errors.New("mux: closed")
	ErrBroken          = errors.New("mux: connection is unusable")
	ErrShortFrame      = errors.New("mux: frame shorter than its correlation id")
	ErrTooManyInFlight = errors.New("mux: no free correlation id")
)

type Handler func(ctx context.Context, request []byte) ([]byte, error)

type Link struct {
	Conn        io.ReadWriteCloser
	Framer      framing.Framer
	Logger      *slog.Logger
	MaxInFlight int
}

type limiter chan struct{}

func (l Link) limiter() limiter {
	if l.MaxInFlight <= 0 {
		return nil
	}
	return make(limiter, l.MaxInFlight)
}

func (l limiter) acquire(ctx context.Context) bool {
	if l == nil {
		return true
	}
	select {
	case l <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

func (l limiter) release() {
	if l != nil {
		<-l
	}
}

func (l Link) logger() *slog.Logger {
	if l.Logger != nil {
		return l.Logger
	}
	return slog.New(slog.DiscardHandler)
}

type Requester interface {
	Do(ctx context.Context, request []byte) ([]byte, error)
	Err() error
	Close() error
}

type Responder interface {
	Serve(ctx context.Context, handler Handler) error
}

type Strategy interface {
	Requester(Link) (Requester, error)
	Responder(Link) (Responder, error)
}

func serveError(ctx context.Context, err error) error {
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

type invalid struct {
	err error
}

func (s invalid) Requester(Link) (Requester, error) { return nil, s.err }
func (s invalid) Responder(Link) (Responder, error) { return nil, s.err }
