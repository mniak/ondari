package framing_test

import (
	"bufio"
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

var angle = framing.Enclosed(framing.Byte('<'), framing.Byte('>'))

func TestPrefixedReadsSeveralFramesWithoutLosingBufferedBytes(t *testing.T) {
	wire := "\x00\x00\x00\x01<one>\x00\x00\x00\x02<two>\x00\x00\x00\x3e<three>"
	want := []string{"\x00\x00\x00\x01one", "\x00\x00\x00\x02two", "\x00\x00\x00\x3ethree"}

	rw, _ := newDuplex([]byte(wire))
	assert.Equal(t, want, readAll(t, framing.Prefixed(4, angle).NewFramer(rw)))

	rw = &duplex{Reader: iotest.OneByteReader(strings.NewReader(wire)), Writer: io.Discard}
	assert.Equal(t, want, readAll(t, framing.Prefixed(4, angle).NewFramer(rw)))

	rw = &duplex{Reader: iotest.HalfReader(strings.NewReader(wire)), Writer: io.Discard}
	assert.Equal(t, want, readAll(t, framing.Prefixed(4, angle).NewFramer(rw)))
}

func TestPrefixedWritesThePrefixOutsideTheInnerFraming(t *testing.T) {
	rw, out := newDuplex(nil)
	f := framing.Prefixed(4, angle).NewFramer(rw)

	require.NoError(t, f.WriteFrame([]byte("\x00\x00\x00\x3ehello")))
	require.NoError(t, f.WriteFrame([]byte("\x00\x00\x00\x3f")))

	assert.Equal(t, "\x00\x00\x00\x3e<hello>\x00\x00\x00\x3f<>", out.String())
}

func TestPrefixedRoundTrip(t *testing.T) {
	frames := [][]byte{
		[]byte("\xff\xff\xff\xffpayload"),
		[]byte("\x00\x00\x00\x00"),
		[]byte("\x01\x02\x03\x04<still data<"),
	}
	rw, out := newDuplex(nil)
	f := framing.Prefixed(4, angle).NewFramer(rw)
	for _, frame := range frames {
		require.NoError(t, f.WriteFrame(frame))
	}

	rw.Reader = bytes.NewReader(out.Bytes())
	for _, want := range frames {
		got, err := f.ReadFrame()
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
}

func TestPrefixedRejections(t *testing.T) {
	t.Run("frame shorter than the prefix", func(t *testing.T) {
		rw, out := newDuplex(nil)
		err := framing.Prefixed(4, angle).NewFramer(rw).WriteFrame([]byte{1, 2})
		assert.ErrorIs(t, err, framing.ErrRejected)
		assert.Zero(t, out.Len())
	})

	t.Run("inner rejection writes nothing, not even the prefix", func(t *testing.T) {
		rw, out := newDuplex(nil)
		f := framing.Prefixed(4, angle).NewFramer(rw)

		err := f.WriteFrame([]byte("\x00\x00\x00\x01a>b"))
		assert.ErrorIs(t, err, framing.ErrRejected)
		assert.ErrorIs(t, err, framing.ErrDelimiterInPayload)
		assert.Zero(t, out.Len())

		require.NoError(t, f.WriteFrame([]byte("\x00\x00\x00\x02ok")))
		assert.Equal(t, "\x00\x00\x00\x02<ok>", out.String())
	})
}

func TestPrefixedEndOfStream(t *testing.T) {
	tests := []struct {
		name string
		wire string
		want error
	}{
		{"clean end", "", io.EOF},
		{"inside the prefix", "\x00\x00", io.ErrUnexpectedEOF},
		{"after the prefix", "\x00\x00\x00\x01", io.ErrUnexpectedEOF},
		{"inside the inner frame", "\x00\x00\x00\x01<abc", io.ErrUnexpectedEOF},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rw, _ := newDuplex([]byte(tt.wire))
			_, err := framing.Prefixed(4, angle).NewFramer(rw).ReadFrame()
			assert.ErrorIs(t, err, tt.want)
		})
	}
}

func TestPrefixedWithOtherInnerFramings(t *testing.T) {
	tests := []struct {
		name  string
		inner framing.Factory
		frame string
		wire  string
	}{
		{"length prefix", framing.LengthPrefix(framing.Uint16BE), "IDxyz", "ID\x00\x03xyz"},
		{"terminator", framing.Terminated(framing.String("\r\n")), "IDxyz", "IDxyz\r\n"},
		{"fixed", framing.Fixed(3), "IDxyz", "IDxyz"},
		{"nested prefix", framing.Prefixed(1, angle), "IDxyz", "IDx<yz>"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rw, out := newDuplex(nil)
			f := framing.Prefixed(2, tt.inner).NewFramer(rw)

			require.NoError(t, f.WriteFrame([]byte(tt.frame)))
			assert.Equal(t, tt.wire, out.String())

			rw.Reader = bytes.NewReader(out.Bytes())
			got, err := f.ReadFrame()
			require.NoError(t, err)
			assert.Equal(t, tt.frame, string(got))
		})
	}
}

func TestPrefixedInvalidSetups(t *testing.T) {
	rw, _ := newDuplex(nil)
	for name, factory := range map[string]framing.Factory{
		"zero size": framing.Prefixed(0, angle),
		"nil inner": framing.Prefixed(4, nil),
		"bad inner": framing.Prefixed(4, framing.Terminated(nil)),
	} {
		t.Run(name, func(t *testing.T) {
			f := factory.NewFramer(rw)
			_, err := f.ReadFrame()
			assert.Error(t, err)
			assert.Error(t, f.WriteFrame([]byte("12345")))
		})
	}
}

func TestBufferedReader(t *testing.T) {
	plain := strings.NewReader("x")
	assert.NotNil(t, framing.BufferedReader(plain))

	br := bufio.NewReader(strings.NewReader("y"))
	assert.Same(t, br, framing.BufferedReader(br))
}

type peekingFramer struct {
	r *bufio.Reader
}

func (f peekingFramer) ReadFrame() ([]byte, error) {
	line, err := f.r.ReadBytes('.')
	if err != nil {
		return nil, err
	}
	return line, nil
}

func (f peekingFramer) WriteFrame([]byte) error { return errors.New("read only") }

func TestCustomInnerFramerSharesTheBufferThroughBufferedReader(t *testing.T) {
	custom := framing.FactoryFunc(func(rw io.ReadWriter) framing.Framer { return peekingFramer{r: framing.BufferedReader(rw)} })
	rw, _ := newDuplex([]byte("Aone.Btwo."))

	assert.Equal(t, []string{"Aone.", "Btwo."}, readAll(t, framing.Prefixed(1, custom).NewFramer(rw)))
}
