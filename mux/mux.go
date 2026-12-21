package mux

import (
	"context"
	"errors"
	"io"
	"log/slog"

	"github.com/mniak/ondari/framing"
)

var (
	// ErrClosed is the error reported by [Requester.Err] after
	// [Requester.Close], and wrapped by the errors of requests that fail
	// because the requester was closed.
	ErrClosed = errors.New("mux: closed")

	// ErrBroken is wrapped, together with the original cause, by the error
	// a requester stores when its channel fails: a read or write error, an
	// interrupted request in [Sequential], or a response without a pending
	// request in [Pipelined]. A broken requester stays broken; every later
	// [Requester.Do] fails with [ErrNotSent].
	ErrBroken = errors.New("mux: connection is unusable")

	// ErrShortFrame is wrapped by the error [Prefix] returns from Unwrap
	// when a frame is shorter than the id.
	ErrShortFrame = errors.New("mux: frame shorter than its correlation id")

	// ErrTooManyInFlight is returned by the built-in [IDs] allocators when
	// they find no free id, and by tagged requesters, wrapped with
	// [ErrNotSent], for the same reason.
	ErrTooManyInFlight = errors.New("mux: no free correlation id")
)

// Handler answers one request on the responder side. It receives the
// request payload, without any correlation id, and returns the response
// payload.
//
// The context is derived from the one passed to [Responder.Serve] and is
// canceled when Serve returns. A non-nil error aborts Serve: the channel is
// closed and Serve returns the error, wrapped. Responders of [Pipelined] and
// the tagged strategies call the handler from several goroutines at once.
type Handler interface {
	Handle(ctx context.Context, request []byte) ([]byte, error)
}

// HandlerFunc is a function that implements [Handler].
type HandlerFunc func(ctx context.Context, request []byte) ([]byte, error)

// Handle calls f(ctx, request).
func (f HandlerFunc) Handle(ctx context.Context, request []byte) ([]byte, error) {
	return f(ctx, request)
}

// Link is the end of a channel that a [Strategy] works with.
type Link struct {
	// Conn is the channel. The mux closes it when the requester is closed
	// or broken, and when a responder stops serving. Its Close must
	// unblock a pending Read or Write.
	Conn io.ReadWriteCloser

	// Framer reads and writes whole frames on Conn. It is required.
	Framer framing.Framer

	// Logger receives diagnostics, such as dropped messages with an
	// unknown or unreadable correlation id. Nil discards them.
	Logger *slog.Logger

	// MaxInFlight limits how many handlers a [Pipelined] or tagged
	// responder runs at the same time; when the limit is reached, it stops
	// reading requests until a handler returns. Zero or negative means no
	// limit. Requesters and the [Sequential] responder ignore it.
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

// Requester is the client end of a link. It sends requests and returns
// their responses. All methods are safe for concurrent use.
type Requester interface {
	// Do sends request and waits for its response, until ctx ends. The
	// request is the payload only; the requester adds any correlation id.
	// Every error the built-in requesters return matches either
	// [ErrNotSent] or [ErrNoResponse] with errors.Is, and also keeps its
	// cause.
	Do(ctx context.Context, request []byte) ([]byte, error)

	// Err returns nil while the requester is usable. Afterwards it returns
	// [ErrClosed] if it was closed, or an error wrapping [ErrBroken] and
	// the cause if the channel failed. Once non-nil, it does not change.
	Err() error

	// Close marks the requester closed and closes the channel. Requests in
	// flight fail with [ErrNoResponse], and later requests fail with
	// [ErrNotSent]. It may be called more than once and while requests are
	// in flight.
	Close() error
}

// Responder is the server end of a link.
type Responder interface {
	// Serve reads requests from the link, calls handler for each one and
	// writes the responses back, until reading fails. It closes the
	// channel before returning. It does not interrupt a blocked read when
	// ctx ends, so closing the channel is the way to stop it.
	//
	// Serve returns nil when the channel reaches io.EOF, the cause of ctx
	// if ctx has ended, and otherwise the error that stopped it, such as a
	// read, write or handler error. Responders of [Pipelined] and the
	// tagged strategies wait for running handlers before returning.
	Serve(ctx context.Context, handler Handler) error
}

// Strategy decides how requests and responses are correlated. Both ends of
// a channel must use the same strategy. A strategy is a plain value that
// can be shared by any number of links at the same time.
type Strategy interface {
	// Requester builds the client end for link. The built-in requesters of
	// [Pipelined] and the tagged strategies start a goroutine that reads
	// responses until the requester is closed or broken. It fails if the
	// strategy was built with invalid arguments.
	Requester(Link) (Requester, error)

	// Responder builds the server end for link. It fails if the strategy
	// was built with invalid arguments.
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
