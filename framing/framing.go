package framing

import (
	"errors"
	"fmt"
	"io"
	"sync"
)

var ErrRejected = errors.New("framing: frame rejected before anything was written")

func reject(err error) error {
	return fmt.Errorf("%w: %w", ErrRejected, err)
}

type Framer interface {
	ReadFrame() ([]byte, error)
	WriteFrame(frame []byte) error
}

type Factory func(rw io.ReadWriter) Framer

type locks struct {
	reading sync.Mutex
	writing sync.Mutex
}

type errFramer struct {
	err error
}

func (f errFramer) ReadFrame() ([]byte, error) { return nil, f.err }
func (f errFramer) WriteFrame([]byte) error    { return f.err }
