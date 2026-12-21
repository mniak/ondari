package framing

import (
	"errors"
	"fmt"
	"io"
)

// Fixed returns a [Factory] for frames of exactly size bytes with no
// boundaries on the wire. Writing a payload of any other length fails with
// [ErrRejected]. Reading returns io.EOF when the channel ends before a frame
// and io.ErrUnexpectedEOF when it ends inside one. A size below 1 makes the
// framer fail every call.
func Fixed(size int) Factory {
	return FactoryFunc(func(rw io.ReadWriter) Framer {
		if size < 1 {
			return errFramer{fmt.Errorf("framing: fixed frame size must be positive, got %d", size)}
		}
		return &fixed{rw: rw, size: size}
	})
}

type fixed struct {
	locks
	rw   io.ReadWriter
	size int
}

func (f *fixed) ReadFrame() ([]byte, error) {
	f.reading.Lock()
	defer f.reading.Unlock()
	return readPayloadExact(f.rw, f.size)
}

func readPayloadExact(r io.Reader, n int) ([]byte, error) {
	buf := make([]byte, n)
	read, err := io.ReadFull(r, buf)
	if err != nil {
		if read == 0 && errors.Is(err, io.EOF) {
			return nil, io.EOF
		}
		return nil, unexpectedEOF(err)
	}
	return buf, nil
}

func (f *fixed) WriteFrame(payload []byte) error {
	if len(payload) != f.size {
		return reject(fmt.Errorf("framing: fixed frame needs exactly %d bytes, got %d", f.size, len(payload)))
	}
	f.writing.Lock()
	defer f.writing.Unlock()
	_, err := f.rw.Write(payload)
	return err
}
