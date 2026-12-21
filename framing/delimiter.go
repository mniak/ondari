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
	// ErrDelimiterInPayload is returned, wrapped in [ErrRejected], by [Reject]
	// when a payload contains the end delimiter.
	ErrDelimiterInPayload = errors.New("framing: payload contains the delimiter")
	// ErrMissingDelimiters is returned, wrapped in [ErrRejected], when
	// [KeepDelimiters] is set and a frame written does not start with the
	// start delimiter and end with the end delimiter.
	ErrMissingDelimiters = errors.New("framing: frame does not carry its delimiters")
	// ErrFrameTooLarge is returned when a body exceeds the maximum size. On
	// write it is wrapped in [ErrRejected] and the channel stays usable; on
	// read the channel is left unusable, since the rest of the frame is still
	// on the wire.
	ErrFrameTooLarge = errors.New("framing: frame exceeds the maximum size")
)

// DefaultMaxSize is the maximum body size, in bytes, used by [Enclosed] and
// [Terminated] unless [MaxSize] or [NoMaxSize] is given.
const DefaultMaxSize = 64 * 1024

// Byte returns a delimiter made of the single byte b.
func Byte(b byte) []byte {
	return []byte{b}
}

// Rune returns a delimiter made of the UTF-8 encoding of r.
func Rune(r rune) []byte {
	return utf8.AppendRune(nil, r)
}

// String returns a delimiter made of the bytes of s.
func String(s string) []byte {
	return []byte(s)
}

// Delimiters holds the delimiters of a framing, as passed to an [Escaping].
// Start is empty for [Terminated].
type Delimiters struct {
	Start []byte
	End   []byte
}

// Escaping decides how payloads that contain the end delimiter are carried.
// It is used by [Enclosed] and [Terminated] through [WithEscaping]. An
// Escaping may be shared by many framers, so implementations should be safe
// for concurrent use.
type Escaping interface {
	// Escape returns the body to write between the delimiters for payload.
	// An error refuses the frame, and is returned wrapped in [ErrRejected].
	Escape(payload []byte, d Delimiters) ([]byte, error)
	// ReadBody reads a body and its end delimiter from r, after the start
	// delimiter if any, and returns the payload without the end delimiter.
	// Errors from r, including [ErrFrameTooLarge], should be returned.
	ReadBody(r *BodyReader, d Delimiters) ([]byte, error)
}

// BodyReader gives an [Escaping] access to the channel while reading a
// body. Bytes consumed through ReadByte and ReadBytes count towards the
// maximum size, which includes the end delimiter; Peek does not consume.
// It is valid only during the ReadBody call it was passed to and is not safe
// for concurrent use.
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

// ReadByte reads one byte. It returns [ErrFrameTooLarge] when the maximum
// size has been reached.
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

// Peek returns the next n bytes without consuming them, with the semantics
// of [bufio.Reader.Peek]. The returned slice is valid only until the next
// read.
func (b *BodyReader) Peek(n int) ([]byte, error) {
	return b.r.Peek(n)
}

// ReadBytes reads until the first occurrence of delim and returns the bytes
// read, delim included. It returns [ErrFrameTooLarge], and no data, when the
// bytes read exceed the maximum size, and any read error together with the
// bytes read before it.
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

// Reject is the default [Escaping]. It writes payloads unchanged and refuses
// those that contain the end delimiter, including across the boundary with
// the end delimiter itself, with [ErrDelimiterInPayload]. When reading, the
// body ends at the first occurrence of the end delimiter.
var Reject Escaping = rejectEscaping{}

// DelimiterOption configures [Enclosed] and [Terminated].
type DelimiterOption func(*delimiterConfig)

type delimiterConfig struct {
	keep     bool
	escaping Escaping
	maxSize  int
}

// KeepDelimiters makes frames read include their delimiters, and requires
// frames written to include them already; a frame that does not fails with
// [ErrMissingDelimiters] wrapped in [ErrRejected]. The delimiters are
// stripped before escaping and added back afterwards, so a frame is byte for
// byte what travels on the channel when no escaping changes it.
func KeepDelimiters() DelimiterOption {
	return func(c *delimiterConfig) { c.keep = true }
}

// WithEscaping sets how payloads containing the end delimiter are handled.
// The default is [Reject]. A nil Escaping makes the framer fail every call.
func WithEscaping(e Escaping) DelimiterOption {
	return func(c *delimiterConfig) { c.escaping = e }
}

// MaxSize sets the largest body, in bytes, accepted between the delimiters
// on the wire after escaping. Writing a larger body fails with
// [ErrFrameTooLarge] wrapped in [ErrRejected]; reading one fails with
// [ErrFrameTooLarge]. n must be positive, otherwise the framer fails every
// call. The default is [DefaultMaxSize].
func MaxSize(n int) DelimiterOption {
	return func(c *delimiterConfig) { c.maxSize = n }
}

// NoMaxSize removes the limit on the body size, so a peer that never sends
// the end delimiter makes the reader buffer without bound.
func NoMaxSize() DelimiterOption {
	return func(c *delimiterConfig) { c.maxSize = -1 }
}

// Enclosed returns a [Factory] for frames written as start, payload, end.
//
// When reading, any bytes before the start delimiter are discarded without
// being kept in memory, then the body is read up to the end delimiter by the
// configured [Escaping]. The channel ending while skipping returns that
// error, such as io.EOF; ending inside a body returns io.ErrUnexpectedEOF.
// Delimiters are copied, so the slices may be reused afterwards. Empty
// delimiters make the framer fail every call. See [DelimiterOption] for the
// options.
func Enclosed(start, end []byte, opts ...DelimiterOption) Factory {
	return delimitedFactory(Delimiters{Start: start, End: end}, true, opts)
}

// Terminated returns a [Factory] for frames written as payload followed by
// end. Everything read up to the end delimiter is the frame. It returns
// io.EOF when the channel ends before any byte of a frame, and
// io.ErrUnexpectedEOF when it ends inside one. The delimiter is copied. An
// empty delimiter makes the framer fail every call. See [DelimiterOption] for
// the options.
func Terminated(end []byte, opts ...DelimiterOption) Factory {
	return delimitedFactory(Delimiters{End: end}, false, opts)
}

func delimitedFactory(d Delimiters, needsStart bool, opts []DelimiterOption) Factory {
	d = Delimiters{Start: bytes.Clone(d.Start), End: bytes.Clone(d.End)}
	cfg := delimiterConfig{escaping: Reject, maxSize: DefaultMaxSize}
	for _, opt := range opts {
		opt(&cfg)
	}
	return FactoryFunc(func(rw io.ReadWriter) Framer {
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
	})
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
