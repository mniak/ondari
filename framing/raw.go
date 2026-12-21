package framing

import (
	"bytes"
	"io"
)

const DefaultRawBufferSize = 64 * 1024

func Raw(bufferSize int) Factory {
	if bufferSize <= 0 {
		bufferSize = DefaultRawBufferSize
	}
	return func(rw io.ReadWriter) Framer {
		return &raw{rw: rw, buf: make([]byte, bufferSize)}
	}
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
