package framing

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
)

type bufferedSource interface {
	BufferedReader() *bufio.Reader
}

// BufferedReader returns the buffered reader to use for r. When r is a
// [bufio.Reader] or a channel given to the inner framing of [Prefixed], its
// existing buffer is returned so that bytes read ahead are not lost;
// otherwise a new [bufio.Reader] wraps r. Framings that buffer reads should
// obtain their reader through it.
func BufferedReader(r io.Reader) *bufio.Reader {
	switch src := r.(type) {
	case bufferedSource:
		return src.BufferedReader()
	case *bufio.Reader:
		return src
	default:
		return bufio.NewReader(r)
	}
}

// Prefixed returns a [Factory] for frames that start with size bytes outside
// the framing of inner, followed by a frame of inner. This places a value such
// as a correlation id before the delimiters of inner.
//
// ReadFrame returns the prefix followed by the frame of inner. WriteFrame
// writes the first size bytes of frame as is and the rest as a frame of
// inner, in a single write; a frame shorter than size fails with
// [ErrRejected], as do rejections of inner. Reading returns io.EOF when the
// channel ends before a frame and io.ErrUnexpectedEOF when it ends anywhere
// inside one. A size below 1 or a nil inner makes the framer fail every
// call.
func Prefixed(size int, inner Factory) Factory {
	return FactoryFunc(func(rw io.ReadWriter) Framer {
		if size < 1 {
			return errFramer{fmt.Errorf("framing: prefix size must be positive, got %d", size)}
		}
		if inner == nil {
			return errFramer{errors.New("framing: prefixed without an inner framing")}
		}
		p := &prefixed{size: size, w: rw, r: BufferedReader(rw)}
		p.inner = inner.NewFramer(prefixedStream{r: p.r, w: &p.buf})
		return p
	})
}

type prefixed struct {
	locks
	size  int
	w     io.Writer
	r     *bufio.Reader
	buf   bytes.Buffer
	inner Framer
}

func (p *prefixed) ReadFrame() ([]byte, error) {
	p.reading.Lock()
	defer p.reading.Unlock()
	prefix := make([]byte, p.size)
	n, err := io.ReadFull(p.r, prefix)
	if err != nil {
		if n == 0 && errors.Is(err, io.EOF) {
			return nil, io.EOF
		}
		return nil, unexpectedEOF(err)
	}
	body, err := p.inner.ReadFrame()
	if err != nil {
		return nil, unexpectedEOF(err)
	}
	return append(prefix, body...), nil
}

func (p *prefixed) WriteFrame(frame []byte) error {
	if len(frame) < p.size {
		return reject(fmt.Errorf("framing: frame has %d bytes, the prefix alone needs %d", len(frame), p.size))
	}
	p.writing.Lock()
	defer p.writing.Unlock()
	p.buf.Reset()
	if err := p.inner.WriteFrame(frame[p.size:]); err != nil {
		return err
	}
	out := make([]byte, 0, p.size+p.buf.Len())
	out = append(out, frame[:p.size]...)
	out = append(out, p.buf.Bytes()...)
	_, err := p.w.Write(out)
	return err
}

type prefixedStream struct {
	r *bufio.Reader
	w io.Writer
}

func (s prefixedStream) Read(b []byte) (int, error)    { return s.r.Read(b) }
func (s prefixedStream) Write(b []byte) (int, error)   { return s.w.Write(b) }
func (s prefixedStream) BufferedReader() *bufio.Reader { return s.r }
