package framing_test

import (
	"bytes"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/mniak/ondari/framing"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func delimitedFactories(opts ...framing.DelimiterOption) map[string]framing.Factory {
	return map[string]framing.Factory{
		"terminated":      framing.Terminated(framing.Byte('\n'), opts...),
		"terminated long": framing.Terminated(framing.String("\r\n\r\n"), opts...),
		"enclosed":        framing.Enclosed(framing.Byte('['), framing.Byte(']'), opts...),
		"enclosed long":   framing.Enclosed(framing.String("BEGIN"), framing.String("END"), opts...),
	}
}

func roundTrip(t *testing.T, factory framing.Factory, payload []byte) ([]byte, error, error) {
	t.Helper()
	rw, out := newDuplex(nil)
	writeErr := factory.NewFramer(rw).WriteFrame(payload)
	if writeErr != nil {
		return nil, writeErr, nil
	}
	rw.Reader = bytes.NewReader(out.Bytes())
	got, readErr := factory.NewFramer(rw).ReadFrame()
	return got, nil, readErr
}

func TestDefaultMaximumSize(t *testing.T) {
	assert.Equal(t, 64*1024, framing.DefaultMaxSize)
	for name, factory := range delimitedFactories() {
		t.Run(name, func(t *testing.T) {
			payload := bytes.Repeat([]byte("x"), framing.DefaultMaxSize)
			got, writeErr, readErr := roundTrip(t, factory, payload)
			require.NoError(t, writeErr)
			require.NoError(t, readErr)
			assert.Equal(t, payload, got)

			_, writeErr, _ = roundTrip(t, factory, append(payload, 'x'))
			assert.ErrorIs(t, writeErr, framing.ErrRejected)
			assert.ErrorIs(t, writeErr, framing.ErrFrameTooLarge)
		})
	}
}

func TestCustomMaximumSize(t *testing.T) {
	for name, factory := range delimitedFactories(framing.MaxSize(4)) {
		t.Run(name, func(t *testing.T) {
			got, writeErr, readErr := roundTrip(t, factory, []byte("abcd"))
			require.NoError(t, writeErr)
			require.NoError(t, readErr)
			assert.Equal(t, "abcd", string(got))

			rw, out := newDuplex(nil)
			err := factory.NewFramer(rw).WriteFrame([]byte("abcde"))
			assert.ErrorIs(t, err, framing.ErrRejected)
			assert.ErrorIs(t, err, framing.ErrFrameTooLarge)
			assert.Zero(t, out.Len())
		})
	}
}

func TestReadingAnOversizedFrameFails(t *testing.T) {
	tests := map[string]struct {
		factory framing.Factory
		wire    string
	}{
		"terminated":             {framing.Terminated(framing.Byte('\n'), framing.MaxSize(4)), "abcde\n"},
		"terminated long":        {framing.Terminated(framing.String("\r\n\r\n"), framing.MaxSize(4)), "abcde\r\n\r\n"},
		"terminated no end":      {framing.Terminated(framing.Byte('\n'), framing.MaxSize(4)), strings.Repeat("z", 100_000)},
		"enclosed":               {framing.Enclosed(framing.Byte('['), framing.Byte(']'), framing.MaxSize(4)), "[abcde]"},
		"enclosed long":          {framing.Enclosed(framing.String("BEGIN"), framing.String("END"), framing.MaxSize(4)), "BEGINabcdeEND"},
		"end split at the limit": {framing.Terminated(framing.String("END"), framing.MaxSize(4)), "abcdEN"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			for _, reader := range []io.Reader{strings.NewReader(tt.wire), iotest.OneByteReader(strings.NewReader(tt.wire))} {
				_, err := tt.factory.NewFramer(&duplex{Reader: reader, Writer: io.Discard}).ReadFrame()
				if name == "end split at the limit" {
					assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
					continue
				}
				assert.ErrorIs(t, err, framing.ErrFrameTooLarge)
			}
		})
	}
}

func TestMaximumSizeDoesNotBufferTheOversizedFrame(t *testing.T) {
	endless := io.MultiReader(strings.NewReader("["), &repeatReader{data: []byte("z")})
	f := framing.Enclosed(framing.Byte('['), framing.Byte(']'), framing.MaxSize(1024)).NewFramer(&duplex{Reader: endless, Writer: io.Discard})

	_, err := f.ReadFrame()

	assert.ErrorIs(t, err, framing.ErrFrameTooLarge)
}

func TestMaximumSizeCountsTheBytesOnTheWire(t *testing.T) {
	factory := framing.Enclosed(framing.Byte('<'), framing.Byte('>'), framing.WithEscaping(escapeByte('\\')), framing.MaxSize(4))

	got, writeErr, readErr := roundTrip(t, factory, []byte("a>b"))
	require.NoError(t, writeErr)
	require.NoError(t, readErr)
	assert.Equal(t, "a>b", string(got))

	_, writeErr, _ = roundTrip(t, factory, []byte("a>>b"))
	assert.ErrorIs(t, writeErr, framing.ErrFrameTooLarge)

	rw, _ := newDuplex([]byte(`<a\>\>b>`))
	_, err := factory.NewFramer(rw).ReadFrame()
	assert.ErrorIs(t, err, framing.ErrFrameTooLarge)
}

func TestMaximumSizeIgnoresTheDelimitersAndTheGarbageBeforeThem(t *testing.T) {
	f := framing.Enclosed(framing.String("BEGIN"), framing.String("END"), framing.MaxSize(2), framing.KeepDelimiters())
	rw, _ := newDuplex([]byte(strings.Repeat("noise", 1000) + "BEGINokEND"))

	got, err := f.NewFramer(rw).ReadFrame()

	require.NoError(t, err)
	assert.Equal(t, "BEGINokEND", string(got))
}

func TestNoMaximumSize(t *testing.T) {
	for name, factory := range delimitedFactories(framing.NoMaxSize()) {
		t.Run(name, func(t *testing.T) {
			payload := bytes.Repeat([]byte("x"), 3*framing.DefaultMaxSize)
			got, writeErr, readErr := roundTrip(t, factory, payload)
			require.NoError(t, writeErr)
			require.NoError(t, readErr)
			assert.Equal(t, payload, got)
		})
	}
}

func TestInvalidMaximumSizes(t *testing.T) {
	for _, n := range []int{0, -5} {
		f := framing.Terminated(framing.Byte('\n'), framing.MaxSize(n)).NewFramer(&duplex{Reader: strings.NewReader("a\n"), Writer: io.Discard})
		_, err := f.ReadFrame()
		assert.Error(t, err)
	}
}
