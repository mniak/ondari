package framing

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"io"
	"sync"
)

// Direction tells an [Observer] whether a frame was read or written.
type Direction int

const (
	// Inbound marks a frame read from the channel.
	Inbound Direction = iota + 1
	// Outbound marks a frame written to the channel.

	Outbound
)

// String returns "in" for [Inbound], "out" for [Outbound], and
// "Direction(n)" otherwise.
func (d Direction) String() string {
	switch d {
	case Inbound:
		return "in"
	case Outbound:
		return "out"
	default:
		return fmt.Sprintf("Direction(%d)", int(d))
	}
}

// Observer is told about every frame read or written successfully. The frame
// is a copy owned by the observer. Observe may be called concurrently, once
// for a read and once for a write, and blocks the framer while it runs.
type Observer interface {
	Observe(dir Direction, frame []byte)
}

// ObserverFunc is a function that implements [Observer].
type ObserverFunc func(dir Direction, frame []byte)

// Observe calls f(dir, frame).
func (f ObserverFunc) Observe(dir Direction, frame []byte) { f(dir, frame) }

// Observe returns a [Factory] that wraps the framers of f and calls each
// observer, in order, after every successful ReadFrame and WriteFrame. Frames
// that fail are not reported. Frames are reported as seen by the caller of
// the framer, that is the payload without the boundaries added by f. Without
// observers, Observe returns f itself.
func Observe(f Factory, observers ...Observer) Factory {
	if len(observers) == 0 {
		return f
	}
	return FactoryFunc(func(rw io.ReadWriter) Framer {
		return &observed{inner: f.NewFramer(rw), observers: observers}
	})
}

type observed struct {
	locks
	inner     Framer
	observers []Observer
}

func (o *observed) ReadFrame() ([]byte, error) {
	o.reading.Lock()
	defer o.reading.Unlock()
	frame, err := o.inner.ReadFrame()
	if err == nil {
		o.notify(Inbound, frame)
	}
	return frame, err
}

func (o *observed) WriteFrame(frame []byte) error {
	o.writing.Lock()
	defer o.writing.Unlock()
	err := o.inner.WriteFrame(frame)
	if err == nil {
		o.notify(Outbound, frame)
	}
	return err
}

func (o *observed) notify(dir Direction, frame []byte) {
	for _, observe := range o.observers {
		observe.Observe(dir, bytes.Clone(frame))
	}
}

// Dump returns an [Observer] that writes every frame to w as a hex dump,
// preceded by "<<" for inbound frames or ">>" for outbound frames and the
// frame length. It is safe for concurrent use, and write errors are ignored.
func Dump(w io.Writer) Observer {
	var mu sync.Mutex
	return ObserverFunc(func(dir Direction, frame []byte) {
		mu.Lock()
		defer mu.Unlock()
		arrow := "<<"
		if dir == Outbound {
			arrow = ">>"
		}
		fmt.Fprintf(w, "%s %d bytes\n%s", arrow, len(frame), hex.Dump(frame))
	})
}
