package framing

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"unicode/utf8"
)

var (
	ErrDelimiterInPayload = errors.New("framing: payload contains the delimiter")
	ErrMissingDelimiters  = errors.New("framing: frame does not carry its delimiters")
	ErrFrameTooLarge      = errors.New("framing: frame exceeds the maximum size")
)

const DefaultMaxSize = 64 * 1024

func Byte(b byte) []byte {
	return []byte{b}
}

func Rune(r rune) []byte {
	return utf8.AppendRune(nil, r)
}

func String(s string) []byte {
	return []byte(s)
}

type Delimiters struct {
	Start []byte
	End   []byte
}

type Escaping interface {
	Escape(payload []byte, d Delimiters) ([]byte, error)
	ReadBody(r *BodyReader, d Delimiters) ([]byte, error)
}

type BodyReader struct {
	r         *bufio.Reader
	remaining int
}

func (b *BodyReader) consume(n int) error {
	if b.remaining < 0 {
		return nil
	}
	if n > b.remaining {
		b.remaining = 0
		return ErrFrameTooLarge
	}
	b.remaining -= n
	return nil
}

func (b *BodyReader) ReadByte() (byte, error) {
	if b.remaining == 0 {
		return 0, ErrFrameTooLarge
	}
	c, err := b.r.ReadByte()
	if err != nil {
		return 0, err
	}
	return c, b.consume(1)
}

func (b *BodyReader) Peek(n int) ([]byte, error) {
	return b.r.Peek(n)
}

func (b *BodyReader) ReadBytes(delim byte) ([]byte, error) {
	var out []byte
	for {
		chunk, err := b.r.ReadSlice(delim)
		if limitErr := b.consume(len(chunk)); limitErr != nil {
			return nil, limitErr
		}
		out = append(out, chunk...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		return out, err
	}
}

var Reject Escaping = rejectEscaping{}

type DelimiterOption func(*delimiterConfig)

type delimiterConfig struct {
	keep     bool
	escaping Escaping
	maxSize  int
}

func KeepDelimiters() DelimiterOption {
	return func(c *delimiterConfig) { c.keep = true }
}

func WithEscaping(e Escaping) DelimiterOption {
	return func(c *delimiterConfig) { c.escaping = e }
}

func MaxSize(n int) DelimiterOption {
	return func(c *delimiterConfig) { c.maxSize = n }
}

func NoMaxSize() DelimiterOption {
	return func(c *delimiterConfig) { c.maxSize = -1 }
}

func Enclosed(start, end []byte, opts ...DelimiterOption) Factory {
	return delimitedFactory(Delimiters{Start: start, End: end}, true, opts)
}

func Terminated(end []byte, opts ...DelimiterOption) Factory {
	return delimitedFactory(Delimiters{End: end}, false, opts)
}

func delimitedFactory(d Delimiters, needsStart bool, opts []DelimiterOption) Factory {
	d = Delimiters{Start: bytes.Clone(d.Start), End: bytes.Clone(d.End)}
	cfg := delimiterConfig{escaping: Reject, maxSize: DefaultMaxSize}
	for _, opt := range opts {
		opt(&cfg)
	}
	return func(rw io.ReadWriter) Framer {
		switch {
		case needsStart && len(d.Start) == 0:
			return errFramer{errors.New("framing: empty start delimiter")}
		case len(d.End) == 0:
			return errFramer{errors.New("framing: empty end delimiter")}
		case cfg.escaping == nil:
			return errFramer{errors.New("framing: nil escaping")}
		case cfg.maxSize == 0 || cfg.maxSize < -1:
			return errFramer{fmt.Errorf("framing: maximum size must be positive, got %d", cfg.maxSize)}
		}
		return &delimited{w: rw, r: BufferedReader(rw), d: d, cfg: cfg}
	}
}

type delimited struct {
	locks
	w   io.Writer
	r   *bufio.Reader
	d   Delimiters
	cfg delimiterConfig
}

func (f *delimited) ReadFrame() ([]byte, error) {
	f.reading.Lock()
	defer f.reading.Unlock()
	if len(f.d.Start) > 0 {
		if err := f.skipToStart(); err != nil {
			return nil, err
		}
	} else if _, err := f.r.Peek(1); err != nil {
		return nil, err
	}
	limit := -1
	if f.cfg.maxSize > 0 {
		limit = f.cfg.maxSize + len(f.d.End)
	}
	body, err := f.cfg.escaping.ReadBody(&BodyReader{r: f.r, remaining: limit}, f.d)
	if errors.Is(err, io.EOF) {
		return nil, io.ErrUnexpectedEOF
	}
	if err != nil {
		return nil, err
	}
	if !f.cfg.keep {
		return body, nil
	}
	frame := make([]byte, 0, len(f.d.Start)+len(body)+len(f.d.End))
	frame = append(frame, f.d.Start...)
	frame = append(frame, body...)
	return append(frame, f.d.End...), nil
}

func (f *delimited) skipToStart() error {
	last := f.d.Start[len(f.d.Start)-1]
	var seen []byte
	for {
		chunk, err := f.r.ReadSlice(last)
		if err != nil && !errors.Is(err, bufio.ErrBufferFull) {
			return err
		}
		seen = append(seen, chunk...)
		if err == nil && bytes.HasSuffix(seen, f.d.Start) {
			return nil
		}
		if keep := len(f.d.Start) - 1; len(seen) > keep {
			seen = append(seen[:0], seen[len(seen)-keep:]...)
		}
	}
}

func (f *delimited) WriteFrame(frame []byte) error {
	payload := frame
	if f.cfg.keep {
		if len(frame) < len(f.d.Start)+len(f.d.End) || !bytes.HasPrefix(frame, f.d.Start) || !bytes.HasSuffix(frame, f.d.End) {
			return reject(fmt.Errorf("%w: expected %q ... %q", ErrMissingDelimiters, f.d.Start, f.d.End))
		}
		payload = frame[len(f.d.Start) : len(frame)-len(f.d.End)]
	}
	body, err := f.cfg.escaping.Escape(payload, f.d)
	if err != nil {
		return reject(err)
	}
	if f.cfg.maxSize > 0 && len(body) > f.cfg.maxSize {
		return reject(fmt.Errorf("%w: %d bytes, the maximum is %d", ErrFrameTooLarge, len(body), f.cfg.maxSize))
	}
	out := make([]byte, 0, len(f.d.Start)+len(body)+len(f.d.End))
	out = append(out, f.d.Start...)
	out = append(out, body...)
	out = append(out, f.d.End...)
	f.writing.Lock()
	defer f.writing.Unlock()
	_, err = f.w.Write(out)
	return err
}

type rejectEscaping struct{}

func (rejectEscaping) Escape(payload []byte, d Delimiters) ([]byte, error) {
	wire := append(bytes.Clone(payload), d.End...)
	if bytes.Index(wire, d.End) != len(payload) {
		return nil, ErrDelimiterInPayload
	}
	return payload, nil
}

func (rejectEscaping) ReadBody(r *BodyReader, d Delimiters) ([]byte, error) {
	last := d.End[len(d.End)-1]
	var body []byte
	for {
		chunk, err := r.ReadBytes(last)
		body = append(body, chunk...)
		if err != nil {
			return nil, err
		}
		if bytes.HasSuffix(body, d.End) {
			return body[:len(body)-len(d.End)], nil
		}
	}
}
