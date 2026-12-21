package framing

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

var (
	ErrInvalidHeader = errors.New("framing: invalid length header")
	ErrTooLarge      = errors.New("framing: payload too large for the length header")
)

type Header interface {
	Size() int
	Encode(payloadLen int) ([]byte, error)
	Decode(header []byte) (payloadLen int, err error)
}

var (
	Uint8    Header = uint8Header{}
	Uint16BE Header = uint16Header{order: binary.BigEndian}
	Uint16LE Header = uint16Header{order: binary.LittleEndian}
)

type uint8Header struct{}

func (uint8Header) Size() int { return 1 }

func (uint8Header) Encode(n int) ([]byte, error) {
	if n < 0 || n > 0xFF {
		return nil, fmt.Errorf("%w: %d bytes do not fit in 1 byte", ErrTooLarge, n)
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
		return nil, fmt.Errorf("%w: %d bytes do not fit in 2 bytes", ErrTooLarge, n)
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

func LengthPrefix(h Header) Factory {
	return func(rw io.ReadWriter) Framer {
		if h == nil {
			return errFramer{errors.New("framing: length prefix without a header")}
		}
		if h.Size() < 1 {
			return errFramer{fmt.Errorf("%w: header size must be positive", ErrInvalidHeader)}
		}
		return &lengthPrefix{rw: rw, header: h, buf: make([]byte, h.Size())}
	}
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
