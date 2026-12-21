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

var ErrNoDeadline = errors.New("channel: deadlines not supported")

type Direction int

const (
	Received Direction = iota
	Sent
	Closed
)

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

type Event struct {
	Direction Direction
	Data      []byte
	Err       error
}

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

type Traced struct {
	rw io.ReadWriteCloser
	fn func(Event)
}

func Trace(rw io.ReadWriteCloser, fn func(Event)) *Traced {
	return &Traced{rw: rw, fn: fn}
}

func (t *Traced) Read(p []byte) (int, error) {
	n, err := t.rw.Read(p)
	if n > 0 || err != nil {
		t.fn(Event{Direction: Received, Data: clone(p[:n]), Err: err})
	}
	return n, err
}

func (t *Traced) Write(p []byte) (int, error) {
	n, err := t.rw.Write(p)
	t.fn(Event{Direction: Sent, Data: clone(p[:n]), Err: err})
	return n, err
}

func (t *Traced) Close() error {
	err := t.rw.Close()
	t.fn(Event{Direction: Closed, Err: err})
	return err
}

func (t *Traced) SetDeadline(d time.Time) error {
	if c, ok := t.rw.(interface{ SetDeadline(time.Time) error }); ok {
		return c.SetDeadline(d)
	}
	return ErrNoDeadline
}

func (t *Traced) SetReadDeadline(d time.Time) error {
	if c, ok := t.rw.(interface{ SetReadDeadline(time.Time) error }); ok {
		return c.SetReadDeadline(d)
	}
	return ErrNoDeadline
}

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

func TraceToLogger(logger *slog.Logger, level slog.Level) func(Event) {
	return func(e Event) {
		logger.Log(context.Background(), level, "channel traffic", "event", e)
	}
}
