package framing

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

var (
	// ErrInvalidHeader is returned when a [Header] has a non-positive size,
	// decodes to a negative length, is given or encodes to the wrong number of
	// bytes. On write it is wrapped in [ErrRejected].
	ErrInvalidHeader = errors.New("framing: invalid length header")
	// ErrLengthOverflow is returned by the built-in headers, wrapped in
	// [ErrRejected] by [LengthPrefix], when a payload length does not fit in
	// the header, such as 300 bytes with [Uint8]. It is about the range of
	// the header, unlike [ErrFrameTooLarge], which is about a size limit.
	ErrLengthOverflow = errors.New("framing: payload length does not fit in the length header")
)

// Header encodes and decodes the length header of [LengthPrefix].
// Implementations should be safe for concurrent use, since a header is shared
// by every framer of a factory.
type Header interface {
	// Size returns the length of the header in bytes. It must be positive
	// and constant.
	Size() int
	// Encode returns the header for a payload of payloadLen bytes, exactly
	// Size bytes long. An error refuses the frame.
	Encode(payloadLen int) ([]byte, error)
	// Decode returns the payload length carried by a header of Size bytes.
	Decode(header []byte) (payloadLen int, err error)
}

var (
	// Uint8 is a one-byte header, for payloads of up to 255 bytes.
	Uint8 Header = uint8Header{}
	// Uint16BE is a two-byte big-endian header, for payloads of up to 65535
	// bytes.
	Uint16BE Header = uint16Header{order: binary.BigEndian}
	// Uint16LE is a two-byte little-endian header, for payloads of up to
	// 65535 bytes.
	Uint16LE Header = uint16Header{order: binary.LittleEndian}
)

type uint8Header struct{}

func (uint8Header) Size() int { return 1 }

func (uint8Header) Encode(n int) ([]byte, error) {
	if n < 0 || n > 0xFF {
		return nil, fmt.Errorf("%w: %d bytes do not fit in 1 byte", ErrLengthOverflow, n)
	}
	return []byte{byte(n)}, nil
}

func (uint8Header) Decode(h []byte) (int, error) {
	if len(h) != 1 {
		return 0, fmt.Errorf("%w: expected 1 byte, got %d", ErrInvalidHeader, len(h))
	}
	return int(h[0]), nil
}

type uint16Header struct {
	order binary.ByteOrder
}

func (uint16Header) Size() int { return 2 }

func (h uint16Header) Encode(n int) ([]byte, error) {
	if n < 0 || n > 0xFFFF {
		return nil, fmt.Errorf("%w: %d bytes do not fit in 2 bytes", ErrLengthOverflow, n)
	}
	b := make([]byte, 2)
	h.order.PutUint16(b, uint16(n))
	return b, nil
}

func (h uint16Header) Decode(b []byte) (int, error) {
	if len(b) != 2 {
		return 0, fmt.Errorf("%w: expected 2 bytes, got %d", ErrInvalidHeader, len(b))
	}
	return int(h.order.Uint16(b)), nil
}

const eagerAllocLimit = 64 * 1024

// LengthPrefix returns a [Factory] for frames written as a length header
// encoded by h, followed by the payload.
//
// Writing fails with [ErrRejected] when h cannot encode the length or
// encodes it to other than h.Size() bytes. Reading returns the error of the
// header read as is, such as io.EOF between frames, the error of h.Decode,
// [ErrInvalidHeader] for a negative length, and io.ErrUnexpectedEOF when the
// channel ends inside the payload. Payloads above 64 KiB are not allocated
// in full before their bytes arrive. A nil header or one with a size below 1
// makes the framer fail every call.
func LengthPrefix(h Header) Factory {
	return FactoryFunc(func(rw io.ReadWriter) Framer {
		if h == nil {
			return errFramer{errors.New("framing: length prefix without a header")}
		}
		if h.Size() < 1 {
			return errFramer{fmt.Errorf("%w: header size must be positive", ErrInvalidHeader)}
		}
		return &lengthPrefix{rw: rw, header: h, buf: make([]byte, h.Size())}
	})
}

type lengthPrefix struct {
	locks
	rw     io.ReadWriter
	header Header
	buf    []byte
}

func (f *lengthPrefix) ReadFrame() ([]byte, error) {
	f.reading.Lock()
	defer f.reading.Unlock()
	if _, err := io.ReadFull(f.rw, f.buf); err != nil {
		return nil, err
	}
	n, err := f.header.Decode(f.buf)
	if err != nil {
		return nil, err
	}
	if n < 0 {
		return nil, fmt.Errorf("%w: negative length %d", ErrInvalidHeader, n)
	}
	return readPayload(f.rw, n)
}

func readPayload(r io.Reader, n int) ([]byte, error) {
	if n <= eagerAllocLimit {
		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, unexpectedEOF(err)
		}
		return payload, nil
	}
	var buf bytes.Buffer
	got, err := io.CopyN(&buf, r, int64(n))
	if err != nil {
		if got < int64(n) {
			return nil, unexpectedEOF(err)
		}
		return nil, err
	}
	return buf.Bytes(), nil
}

func unexpectedEOF(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

func (f *lengthPrefix) WriteFrame(payload []byte) error {
	hdr, err := f.header.Encode(len(payload))
	if err != nil {
		return reject(err)
	}
	if len(hdr) != len(f.buf) {
		return reject(fmt.Errorf("%w: header encoded to %d bytes, expected %d", ErrInvalidHeader, len(hdr), len(f.buf)))
	}
	out := make([]byte, 0, len(hdr)+len(payload))
	out = append(out, hdr...)
	out = append(out, payload...)
	f.writing.Lock()
	defer f.writing.Unlock()
	_, err = f.rw.Write(out)
	return err
}
