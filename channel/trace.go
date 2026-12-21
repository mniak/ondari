package channel

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"sync"
	"time"
)

// ErrNoDeadline is returned by the deadline methods of [Traced] when the
// wrapped channel has no such method.
var ErrNoDeadline = errors.New("channel: deadlines not supported")

// Direction tells what happened in an [Event].
type Direction int

const (
	// Received means bytes were read from the channel.
	Received Direction = iota
	// Sent means bytes were written to the channel.
	Sent
	// Closed means the channel was closed.
	Closed
)

// String returns "received", "sent" or "closed", or "unknown" for any
// other value.
func (d Direction) String() string {
	switch d {
	case Received:
		return "received"
	case Sent:
		return "sent"
	case Closed:
		return "closed"
	default:
		return "unknown"
	}
}

// Event describes a single read, write or close seen by [Trace].
type Event struct {
	// Direction tells whether the event is a read, a write or a close.
	Direction Direction
	// Data holds the bytes read or written; it is a copy owned by the
	// receiver of the event, and nil when no bytes were transferred.
	Data []byte
	// Err is the error returned by the read, write or close, if any.
	Err error
}

// LogValue implements [slog.LogValuer]. It returns a group with the
// direction and the number of bytes, the bytes in hex and as quoted text
// when there are any, and the error when there is one.
func (e Event) LogValue() slog.Value {
	attrs := []slog.Attr{
		slog.String("direction", e.Direction.String()),
		slog.Int("bytes", len(e.Data)),
	}
	if len(e.Data) > 0 {
		attrs = append(attrs,
			slog.String("hex", hex.EncodeToString(e.Data)),
			slog.String("text", strconv.Quote(string(e.Data))),
		)
	}
	if e.Err != nil {
		attrs = append(attrs, slog.String("error", e.Err.Error()))
	}
	return slog.GroupValue(attrs...)
}

// Traced is a channel that reports its traffic, created by [Trace]. It
// forwards every call to the channel it wraps.
//
// Traced is as safe for concurrent use as the wrapped channel, provided the
// reporting function is safe for concurrent use: a Read and a Write running
// at the same time report their events concurrently.
type Traced struct {
	rw io.ReadWriteCloser
	fn func(Event)
}

// Trace wraps rw so that every read, write and close is reported to fn
// as an [Event]. fn is called synchronously, after the wrapped call
// returns and before its result is returned to the caller, so a slow fn
// slows the channel down. Events are reported in the raw form they take on
// the channel, before any framing.
//
// A read is reported when it returns bytes or an error; a write and a close
// are always reported. The deadline methods of rw, if any, are kept.
//
// [TraceTo] and [TraceToLogger] provide ready-made reporting functions.
func Trace(rw io.ReadWriteCloser, fn func(Event)) *Traced {
	return &Traced{rw: rw, fn: fn}
}

// Read reads from the wrapped channel and reports a [Received] event
// when any bytes or an error were returned.
func (t *Traced) Read(p []byte) (int, error) {
	n, err := t.rw.Read(p)
	if n > 0 || err != nil {
		t.fn(Event{Direction: Received, Data: clone(p[:n]), Err: err})
	}
	return n, err
}

// Write writes to the wrapped channel and reports a [Sent] event with the
// bytes actually written and the error, if any.
func (t *Traced) Write(p []byte) (int, error) {
	n, err := t.rw.Write(p)
	t.fn(Event{Direction: Sent, Data: clone(p[:n]), Err: err})
	return n, err
}

// Close closes the wrapped channel and reports a [Closed] event with the
// error it returned.
func (t *Traced) Close() error {
	err := t.rw.Close()
	t.fn(Event{Direction: Closed, Err: err})
	return err
}

// SetDeadline calls SetDeadline on the wrapped channel, or returns
// [ErrNoDeadline] if it has no such method.
func (t *Traced) SetDeadline(d time.Time) error {
	if c, ok := t.rw.(interface{ SetDeadline(time.Time) error }); ok {
		return c.SetDeadline(d)
	}
	return ErrNoDeadline
}

// SetReadDeadline calls SetReadDeadline on the wrapped channel, or returns
// [ErrNoDeadline] if it has no such method.
func (t *Traced) SetReadDeadline(d time.Time) error {
	if c, ok := t.rw.(interface{ SetReadDeadline(time.Time) error }); ok {
		return c.SetReadDeadline(d)
	}
	return ErrNoDeadline
}

// SetWriteDeadline calls SetWriteDeadline on the wrapped channel, or
// returns [ErrNoDeadline] if it has no such method.
func (t *Traced) SetWriteDeadline(d time.Time) error {
	if c, ok := t.rw.(interface{ SetWriteDeadline(time.Time) error }); ok {
		return c.SetWriteDeadline(d)
	}
	return ErrNoDeadline
}

func clone(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	return append([]byte(nil), b...)
}

// TraceTo returns a reporting function for [Trace] that writes each event
// to w as a line with the direction and the number of bytes, followed by
// indented lines with the bytes in hex and as quoted text when there are
// any, and the error when there is one. Errors writing to w are ignored.
//
// The returned function is safe for concurrent use: events are written one
// at a time, so lines of different events never interleave.
func TraceTo(w io.Writer) func(Event) {
	var mu sync.Mutex
	return func(e Event) {
		mu.Lock()
		defer mu.Unlock()
		fmt.Fprintf(w, "%s %d bytes\n", e.Direction, len(e.Data))
		if len(e.Data) > 0 {
			fmt.Fprintf(w, "  hex:  %s\n", hex.EncodeToString(e.Data))
			fmt.Fprintf(w, "  text: %q\n", e.Data)
		}
		if e.Err != nil {
			fmt.Fprintf(w, "  error: %v\n", e.Err)
		}
	}
}

// TraceToLogger returns a reporting function for [Trace] that logs each
// event to logger at level, with the message "channel traffic" and the
// event under the key "event" (see [Event.LogValue]). It is as safe for
// concurrent use as logger.
func TraceToLogger(logger *slog.Logger, level slog.Level) func(Event) {
	return func(e Event) {
		logger.Log(context.Background(), level, "channel traffic", "event", e)
	}
}
