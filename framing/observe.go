package framing

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"io"
	"sync"
)

type Direction int

const (
	Inbound Direction = iota + 1
	Outbound
)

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

type Observer func(dir Direction, frame []byte)

func Observe(f Factory, observers ...Observer) Factory {
	if len(observers) == 0 {
		return f
	}
	return func(rw io.ReadWriter) Framer {
		return &observed{inner: f(rw), observers: observers}
	}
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
		observe(dir, bytes.Clone(frame))
	}
}

func Dump(w io.Writer) Observer {
	var mu sync.Mutex
	return func(dir Direction, frame []byte) {
		mu.Lock()
		defer mu.Unlock()
		arrow := "<<"
		if dir == Outbound {
			arrow = ">>"
		}
		fmt.Fprintf(w, "%s %d bytes\n%s", arrow, len(frame), hex.Dump(frame))
	}
}
