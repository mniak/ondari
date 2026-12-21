package framing

import (
	"bytes"
	"io"
)

// DefaultRawBufferSize is the read buffer size used by [Raw] when given a
// size that is not positive.
const DefaultRawBufferSize = 64 * 1024

// Raw returns a [Factory] with no framing at all: each ReadFrame returns the
// bytes of a single successful read of up to bufferSize bytes, and each
// WriteFrame writes the payload unchanged. Reads of zero bytes without an
// error are retried. A bufferSize that is not positive selects
// [DefaultRawBufferSize].
//
// A message may arrive split across reads or merged with the next one, so
// Raw suits only channels that preserve message boundaries, or peers that
// send one message and wait for the answer.
func Raw(bufferSize int) Factory {
	if bufferSize <= 0 {
		bufferSize = DefaultRawBufferSize
	}
	return FactoryFunc(func(rw io.ReadWriter) Framer {
		return &raw{rw: rw, buf: make([]byte, bufferSize)}
	})
}

type raw struct {
	locks
	rw  io.ReadWriter
	buf []byte
}

func (f *raw) ReadFrame() ([]byte, error) {
	f.reading.Lock()
	defer f.reading.Unlock()
	for {
		n, err := f.rw.Read(f.buf)
		if n > 0 {
			return bytes.Clone(f.buf[:n]), nil
		}
		if err != nil {
			return nil, err
		}
	}
}

func (f *raw) WriteFrame(payload []byte) error {
	f.writing.Lock()
	defer f.writing.Unlock()
	_, err := f.rw.Write(payload)
	return err
}
