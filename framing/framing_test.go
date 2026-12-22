package framing_test

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/mniak/ondari/framing"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type duplex struct {
	io.Reader
	io.Writer
}

func newDuplex(input []byte) (*duplex, *bytes.Buffer) {
	out := &bytes.Buffer{}
	return &duplex{Reader: bytes.NewReader(input), Writer: out}, out
}

func TestLengthPrefixWire(t *testing.T) {
	tests := []struct {
		name    string
		header  framing.Header
		payload []byte
		wire    []byte
	}{
		{"uint8", framing.Uint8, []byte("abc"), []byte{3, 'a', 'b', 'c'}},
		{"uint16 big endian", framing.Uint16BE, []byte("abc"), []byte{0, 3, 'a', 'b', 'c'}},
		{"uint16 little endian", framing.Uint16LE, []byte("abc"), []byte{3, 0, 'a', 'b', 'c'}},
		{"uint16 big endian empty", framing.Uint16BE, []byte{}, []byte{0, 0}},
		{"uint16 big endian 256 bytes", framing.Uint16BE, bytes.Repeat([]byte{'x'}, 256), append([]byte{1, 0}, bytes.Repeat([]byte{'x'}, 256)...)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rw, out := newDuplex(tt.wire)
			f := framing.LengthPrefix(tt.header).NewFramer(rw)

			require.NoError(t, f.WriteFrame(tt.payload))
			assert.Equal(t, tt.wire, out.Bytes())

			got, err := f.ReadFrame()
			require.NoError(t, err)
			assert.Equal(t, tt.payload, got)
		})
	}
}

func TestLengthPrefixReadsSeveralFramesAndFragments(t *testing.T) {
	var wire []byte
	wire = append(wire, 0, 2, 'h', 'i')
	wire = append(wire, 0, 0)
	wire = append(wire, 0, 5, 'w', 'o', 'r', 'l', 'd')

	rw := &duplex{Reader: iotest.OneByteReader(bytes.NewReader(wire)), Writer: io.Discard}
	f := framing.LengthPrefix(framing.Uint16BE).NewFramer(rw)

	for _, want := range []string{"hi", "", "world"} {
		got, err := f.ReadFrame()
		require.NoError(t, err)
		assert.Equal(t, want, string(got))
	}
	_, err := f.ReadFrame()
	assert.ErrorIs(t, err, io.EOF)
}

func TestLengthPrefixTruncated(t *testing.T) {
	tests := []struct {
		name string
		wire []byte
		want error
	}{
		{"empty stream", nil, io.EOF},
		{"partial header", []byte{0}, io.ErrUnexpectedEOF},
		{"missing payload", []byte{0, 4}, io.ErrUnexpectedEOF},
		{"partial payload", []byte{0, 4, 'a', 'b'}, io.ErrUnexpectedEOF},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rw, _ := newDuplex(tt.wire)
			_, err := framing.LengthPrefix(framing.Uint16BE).NewFramer(rw).ReadFrame()
			assert.ErrorIs(t, err, tt.want)
		})
	}
}

func TestLengthPrefixRejectsPayloadsThatDoNotFitTheHeader(t *testing.T) {
	tests := []struct {
		name   string
		header framing.Header
		size   int
	}{
		{"uint8", framing.Uint8, 256},
		{"uint16 big endian", framing.Uint16BE, 65536},
		{"uint16 little endian", framing.Uint16LE, 65536},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rw, out := newDuplex(nil)
			err := framing.LengthPrefix(tt.header).NewFramer(rw).WriteFrame(make([]byte, tt.size))
			assert.ErrorIs(t, err, framing.ErrLengthOverflow)
			assert.ErrorIs(t, err, framing.ErrRejected)
			assert.Zero(t, out.Len())
		})
	}
}

func TestLengthPrefixLargestFramesThatFit(t *testing.T) {
	rw, out := newDuplex(nil)
	f := framing.LengthPrefix(framing.Uint16BE).NewFramer(rw)
	payload := bytes.Repeat([]byte{7}, 65535)

	require.NoError(t, f.WriteFrame(payload))
	rw.Reader = bytes.NewReader(out.Bytes())

	got, err := f.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, payload, got)
}

type asciiDecimal4 struct{}

func (asciiDecimal4) Size() int { return 4 }

func (asciiDecimal4) Encode(n int) ([]byte, error) {
	if n > 9999 {
		return nil, framing.ErrLengthOverflow
	}
	b := []byte("0000")
	for i := 3; i >= 0 && n > 0; i-- {
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return b, nil
}

func (asciiDecimal4) Decode(h []byte) (int, error) {
	n := 0
	for _, c := range h {
		if c < '0' || c > '9' {
			return 0, framing.ErrInvalidHeader
		}
		n = n*10 + int(c-'0')
	}
	return n, nil
}

type uint32Header struct{}

func (uint32Header) Size() int { return 4 }

func (uint32Header) Encode(n int) ([]byte, error) {
	return []byte{byte(n >> 24), byte(n >> 16), byte(n >> 8), byte(n)}, nil
}

func (uint32Header) Decode(h []byte) (int, error) {
	return int(h[0])<<24 | int(h[1])<<16 | int(h[2])<<8 | int(h[3]), nil
}

func TestLengthPrefixWithCustomHeader(t *testing.T) {
	t.Run("ascii decimal", func(t *testing.T) {
		rw, out := newDuplex([]byte("0005hello0002ok"))
		f := framing.LengthPrefix(asciiDecimal4{}).NewFramer(rw)

		require.NoError(t, f.WriteFrame([]byte("abc")))
		assert.Equal(t, "0003abc", out.String())

		got, err := f.ReadFrame()
		require.NoError(t, err)
		assert.Equal(t, "hello", string(got))
		got, err = f.ReadFrame()
		require.NoError(t, err)
		assert.Equal(t, "ok", string(got))
	})

	t.Run("invalid header from the wire", func(t *testing.T) {
		rw, _ := newDuplex([]byte("00x5hello"))
		_, err := framing.LengthPrefix(asciiDecimal4{}).NewFramer(rw).ReadFrame()
		assert.ErrorIs(t, err, framing.ErrInvalidHeader)
	})

	t.Run("four bytes frames larger than any native header", func(t *testing.T) {
		payload := bytes.Repeat([]byte{'z'}, 200_000)
		rw, out := newDuplex(nil)
		f := framing.LengthPrefix(uint32Header{}).NewFramer(rw)

		require.NoError(t, f.WriteFrame(payload))
		assert.Equal(t, 4+len(payload), out.Len())
		rw.Reader = iotest.HalfReader(bytes.NewReader(out.Bytes()))

		got, err := f.ReadFrame()
		require.NoError(t, err)
		assert.Equal(t, payload, got)
	})

	t.Run("huge announced length with a short stream does not allocate it all", func(t *testing.T) {
		rw, _ := newDuplex([]byte{0x7F, 0xFF, 0xFF, 0xFF, 'a', 'b'})
		_, err := framing.LengthPrefix(uint32Header{}).NewFramer(rw).ReadFrame()
		assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})
}

type brokenHeader struct {
	size    int
	encoded []byte
	decoded int
}

func (h brokenHeader) Size() int                  { return h.size }
func (h brokenHeader) Encode(int) ([]byte, error) { return h.encoded, nil }
func (h brokenHeader) Decode([]byte) (int, error) { return h.decoded, nil }

func TestLengthPrefixMisbehavingHeaders(t *testing.T) {
	t.Run("nil header", func(t *testing.T) {
		rw, _ := newDuplex(nil)
		f := framing.LengthPrefix(nil).NewFramer(rw)
		_, err := f.ReadFrame()
		assert.Error(t, err)
		assert.Error(t, f.WriteFrame([]byte("x")))
	})
	t.Run("non positive size", func(t *testing.T) {
		rw, _ := newDuplex(nil)
		_, err := framing.LengthPrefix(brokenHeader{size: 0}).NewFramer(rw).ReadFrame()
		assert.ErrorIs(t, err, framing.ErrInvalidHeader)
	})
	t.Run("negative decoded length", func(t *testing.T) {
		rw, _ := newDuplex([]byte{0})
		_, err := framing.LengthPrefix(brokenHeader{size: 1, decoded: -1}).NewFramer(rw).ReadFrame()
		assert.ErrorIs(t, err, framing.ErrInvalidHeader)
	})
	t.Run("encoded size differs from declared size", func(t *testing.T) {
		rw, out := newDuplex(nil)
		err := framing.LengthPrefix(brokenHeader{size: 2, encoded: []byte{1}}).NewFramer(rw).WriteFrame([]byte("x"))
		assert.ErrorIs(t, err, framing.ErrInvalidHeader)
		assert.ErrorIs(t, err, framing.ErrRejected)
		assert.Zero(t, out.Len())
	})
}

type failingWriter struct{ err error }

func (w failingWriter) Write([]byte) (int, error) { return 0, w.err }

func TestWriteErrorsArePropagated(t *testing.T) {
	boom := errors.New("boom")
	factories := map[string]framing.Factory{
		"length prefix": framing.LengthPrefix(framing.Uint16BE),
		"delimiter":     framing.Terminated(framing.Byte('\n')),
		"raw":           framing.Raw(0),
		"fixed":         framing.Fixed(1),
	}
	for name, factory := range factories {
		t.Run(name, func(t *testing.T) {
			f := factory.NewFramer(&duplex{Reader: strings.NewReader(""), Writer: failingWriter{boom}})
			assert.ErrorIs(t, f.WriteFrame([]byte("x")), boom)
		})
	}
}

func TestDelimiter(t *testing.T) {
	t.Run("single byte delimiter", func(t *testing.T) {
		rw, out := newDuplex([]byte("one\ntwo\n\nthree\n"))
		f := framing.Terminated(framing.Byte('\n')).NewFramer(rw)

		for _, want := range []string{"one", "two", "", "three"} {
			got, err := f.ReadFrame()
			require.NoError(t, err)
			assert.Equal(t, want, string(got))
		}
		_, err := f.ReadFrame()
		assert.ErrorIs(t, err, io.EOF)

		require.NoError(t, f.WriteFrame([]byte("reply")))
		assert.Equal(t, "reply\n", out.String())
	})

	t.Run("multi byte delimiter", func(t *testing.T) {
		rw, out := newDuplex([]byte("a\r\nb\rc\r\n"))
		f := framing.Terminated([]byte{'\r', '\n'}).NewFramer(rw)

		got, err := f.ReadFrame()
		require.NoError(t, err)
		assert.Equal(t, "a", string(got))
		got, err = f.ReadFrame()
		require.NoError(t, err)
		assert.Equal(t, "b\rc", string(got))

		require.NoError(t, f.WriteFrame([]byte("ok")))
		assert.Equal(t, "ok\r\n", out.String())
	})

	t.Run("delimiter with repeated prefix bytes", func(t *testing.T) {
		rw, _ := newDuplex([]byte("x||y||"))
		f := framing.Terminated([]byte{'|', '|'}).NewFramer(rw)

		got, err := f.ReadFrame()
		require.NoError(t, err)
		assert.Equal(t, "x", string(got))
		got, err = f.ReadFrame()
		require.NoError(t, err)
		assert.Equal(t, "y", string(got))
	})

	t.Run("fragmented reads keep the buffered bytes between frames", func(t *testing.T) {
		rw := &duplex{Reader: iotest.OneByteReader(strings.NewReader("ab;cd;")), Writer: io.Discard}
		f := framing.Terminated(framing.Byte(';')).NewFramer(rw)

		for _, want := range []string{"ab", "cd"} {
			got, err := f.ReadFrame()
			require.NoError(t, err)
			assert.Equal(t, want, string(got))
		}
	})

	t.Run("several frames arriving in one read", func(t *testing.T) {
		rw, _ := newDuplex([]byte("1;2;3;"))
		f := framing.Terminated(framing.Byte(';')).NewFramer(rw)

		for _, want := range []string{"1", "2", "3"} {
			got, err := f.ReadFrame()
			require.NoError(t, err)
			assert.Equal(t, want, string(got))
		}
	})

	t.Run("frames of any size without a maximum", func(t *testing.T) {
		payload := bytes.Repeat([]byte{'q'}, 1_000_000)
		rw, out := newDuplex(nil)
		f := framing.Terminated(framing.Byte(0), framing.NoMaxSize()).NewFramer(rw)

		require.NoError(t, f.WriteFrame(payload))
		rw.Reader = bytes.NewReader(out.Bytes())
		got, err := f.ReadFrame()
		require.NoError(t, err)
		assert.Equal(t, payload, got)
	})

	t.Run("stream ends in the middle of a frame", func(t *testing.T) {
		rw, _ := newDuplex([]byte("complete;partial"))
		f := framing.Terminated(framing.Byte(';')).NewFramer(rw)

		got, err := f.ReadFrame()
		require.NoError(t, err)
		assert.Equal(t, "complete", string(got))
		_, err = f.ReadFrame()
		assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})

	t.Run("payload containing the delimiter is rejected", func(t *testing.T) {
		rw, out := newDuplex(nil)
		err := framing.Terminated([]byte{'\r', '\n'}).NewFramer(rw).WriteFrame([]byte("a\r\nb"))
		assert.ErrorIs(t, err, framing.ErrDelimiterInPayload)
		assert.ErrorIs(t, err, framing.ErrRejected)
		assert.Zero(t, out.Len())
	})

	t.Run("empty delimiter", func(t *testing.T) {
		rw, _ := newDuplex(nil)
		f := framing.Terminated(nil).NewFramer(rw)
		_, err := f.ReadFrame()
		assert.Error(t, err)
		assert.Error(t, f.WriteFrame([]byte("x")))
	})

	t.Run("does not alias the delimiter given by the caller", func(t *testing.T) {
		delimiter := []byte{';'}
		rw, _ := newDuplex([]byte("a;b!"))
		f := framing.Terminated(delimiter).NewFramer(rw)
		delimiter[0] = '!'

		got, err := f.ReadFrame()
		require.NoError(t, err)
		assert.Equal(t, "a", string(got))
	})
}

func TestRaw(t *testing.T) {
	t.Run("returns whatever one read produced", func(t *testing.T) {
		rw := &duplex{Reader: iotest.OneByteReader(strings.NewReader("abc")), Writer: io.Discard}
		f := framing.Raw(0).NewFramer(rw)

		for _, want := range []string{"a", "b", "c"} {
			got, err := f.ReadFrame()
			require.NoError(t, err)
			assert.Equal(t, want, string(got))
		}
		_, err := f.ReadFrame()
		assert.ErrorIs(t, err, io.EOF)
	})

	t.Run("each frame is its own copy", func(t *testing.T) {
		rw := &duplex{Reader: iotest.OneByteReader(strings.NewReader("xy")), Writer: io.Discard}
		f := framing.Raw(0).NewFramer(rw)

		first, err := f.ReadFrame()
		require.NoError(t, err)
		_, err = f.ReadFrame()
		require.NoError(t, err)
		assert.Equal(t, "x", string(first))
	})

	t.Run("buffer size bounds a single read, not the stream", func(t *testing.T) {
		rw, _ := newDuplex([]byte("abcdef"))
		f := framing.Raw(4).NewFramer(rw)

		got, err := f.ReadFrame()
		require.NoError(t, err)
		assert.Equal(t, "abcd", string(got))
		got, err = f.ReadFrame()
		require.NoError(t, err)
		assert.Equal(t, "ef", string(got))
	})

	t.Run("skips empty reads", func(t *testing.T) {
		rw := &duplex{Reader: io.MultiReader(strings.NewReader(""), strings.NewReader("data")), Writer: io.Discard}
		got, err := framing.Raw(0).NewFramer(rw).ReadFrame()
		require.NoError(t, err)
		assert.Equal(t, "data", string(got))
	})

	t.Run("writes the payload as is", func(t *testing.T) {
		rw, out := newDuplex(nil)
		require.NoError(t, framing.Raw(0).NewFramer(rw).WriteFrame([]byte("raw")))
		assert.Equal(t, "raw", out.String())
	})
}

func TestFixed(t *testing.T) {
	t.Run("reads fixed size frames", func(t *testing.T) {
		rw, _ := newDuplex([]byte("abcdef"))
		f := framing.Fixed(3).NewFramer(rw)

		got, err := f.ReadFrame()
		require.NoError(t, err)
		assert.Equal(t, "abc", string(got))
		got, err = f.ReadFrame()
		require.NoError(t, err)
		assert.Equal(t, "def", string(got))
		_, err = f.ReadFrame()
		assert.ErrorIs(t, err, io.EOF)
	})

	t.Run("truncated frame", func(t *testing.T) {
		rw, _ := newDuplex([]byte("ab"))
		_, err := framing.Fixed(3).NewFramer(rw).ReadFrame()
		assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})

	t.Run("write requires the exact size", func(t *testing.T) {
		rw, out := newDuplex(nil)
		f := framing.Fixed(3).NewFramer(rw)

		assert.ErrorIs(t, f.WriteFrame([]byte("ab")), framing.ErrRejected)
		assert.Zero(t, out.Len())
		require.NoError(t, f.WriteFrame([]byte("abc")))
		assert.Equal(t, "abc", out.String())
	})

	t.Run("invalid size", func(t *testing.T) {
		rw, _ := newDuplex(nil)
		_, err := framing.Fixed(0).NewFramer(rw).ReadFrame()
		assert.Error(t, err)
	})
}
