package framing

import (
	"errors"
	"fmt"
	"io"
	"sync"
)

// ErrRejected is wrapped by every error returned when a frame is refused
// before anything was written to the channel, for example because it is too
// large or contains a delimiter. The channel remains usable after such an
// error. Test for it with [errors.Is].
var ErrRejected = errors.New("framing: frame rejected before anything was written")

func reject(err error) error {
	return fmt.Errorf("%w: %w", ErrRejected, err)
}

// Framer reads and writes whole frames on a byte channel.
//
// The framers in this package are safe for concurrent use: reads are
// serialized with each other, writes are serialized with each other, and a
// read may run concurrently with a write.
type Framer interface {
	// ReadFrame blocks until a whole frame has been read and returns its
	// payload. It returns io.EOF when the channel ends between frames and
	// io.ErrUnexpectedEOF when it ends inside one.
	ReadFrame() ([]byte, error)
	// WriteFrame writes frame with its boundaries. Errors that wrap
	// [ErrRejected] mean nothing was written.
	WriteFrame(frame []byte) error
}

// Factory creates a [Framer] for a channel. NewFramer is called once per
// channel. When the configuration is invalid, the returned Framer fails every
// call with the configuration error.
type Factory interface {
	NewFramer(rw io.ReadWriter) Framer
}

// FactoryFunc is a function that implements [Factory].
type FactoryFunc func(rw io.ReadWriter) Framer

// NewFramer calls f(rw).
func (f FactoryFunc) NewFramer(rw io.ReadWriter) Framer { return f(rw) }

type locks struct {
	reading sync.Mutex
	writing sync.Mutex
}

type errFramer struct {
	err error
}

func (f errFramer) ReadFrame() ([]byte, error) { return nil, f.err }
func (f errFramer) WriteFrame([]byte) error    { return f.err }
