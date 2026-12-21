package framing_test

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/mniak/ondari/framing"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDelimiterTokens(t *testing.T) {
	assert.Equal(t, []byte{0x02}, framing.Byte(0x02))
	assert.Equal(t, []byte("["), framing.Rune('['))
	assert.Equal(t, []byte{0xc2, 0xab}, framing.Rune('«'))
	assert.Equal(t, []byte{0xe2, 0x80, 0xb9}, framing.Rune('‹'))
	assert.Equal(t, []byte("-----BEGIN-----"), framing.String("-----BEGIN-----"))
}

func readAll(t *testing.T, f framing.Framer) []string {
	t.Helper()
	var frames []string
	for {
		frame, err := f.ReadFrame()
		if errors.Is(err, io.EOF) {
			return frames
		}
		require.NoError(t, err)
		frames = append(frames, string(frame))
	}
}

func TestEnclosedVariants(t *testing.T) {
	tests := []struct {
		name       string
		start, end []byte
		wire       string
		bare       []string
		kept       []string
	}{
		{
			name:  "byte",
			start: framing.Byte(0x02), end: framing.Byte(0x03),
			wire: "\x02one\x03\x02\x03\x02two\x03",
			bare: []string{"one", "", "two"},
			kept: []string{"\x02one\x03", "\x02\x03", "\x02two\x03"},
		},
		{
			name:  "character",
			start: framing.Rune('«'), end: framing.Rune('»'),
			wire: "«olá»«x»",
			bare: []string{"olá", "x"},
			kept: []string{"«olá»", "«x»"},
		},
		{
			name:  "string",
			start: framing.String("-----BEGIN-----\n"), end: framing.String("-----END-----\n"),
			wire: "-----BEGIN-----\nAAAA\nBBBB\n-----END-----\n-----BEGIN-----\nCC\n-----END-----\n",
			bare: []string{"AAAA\nBBBB\n", "CC\n"},
			kept: []string{
				"-----BEGIN-----\nAAAA\nBBBB\n-----END-----\n",
				"-----BEGIN-----\nCC\n-----END-----\n",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name+"/without delimiters", func(t *testing.T) {
			rw, _ := newDuplex([]byte(tt.wire))
			assert.Equal(t, tt.bare, readAll(t, framing.Enclosed(tt.start, tt.end).NewFramer(rw)))
		})
		t.Run(tt.name+"/keeping delimiters", func(t *testing.T) {
			rw, _ := newDuplex([]byte(tt.wire))
			assert.Equal(t, tt.kept, readAll(t, framing.Enclosed(tt.start, tt.end, framing.KeepDelimiters()).NewFramer(rw)))
		})
		t.Run(tt.name+"/fragmented reads", func(t *testing.T) {
			rw := &duplex{Reader: iotest.OneByteReader(strings.NewReader(tt.wire)), Writer: io.Discard}
			assert.Equal(t, tt.bare, readAll(t, framing.Enclosed(tt.start, tt.end).NewFramer(rw)))
		})
		t.Run(tt.name+"/writing", func(t *testing.T) {
			bare, outBare := newDuplex(nil)
			kept, outKept := newDuplex(nil)
			fb := framing.Enclosed(tt.start, tt.end).NewFramer(bare)
			fk := framing.Enclosed(tt.start, tt.end, framing.KeepDelimiters()).NewFramer(kept)
			for i := range tt.bare {
				require.NoError(t, fb.WriteFrame([]byte(tt.bare[i])))
				require.NoError(t, fk.WriteFrame([]byte(tt.kept[i])))
			}
			assert.Equal(t, tt.wire, outBare.String())
			assert.Equal(t, tt.wire, outKept.String())
		})
	}
}

func TestEnclosedIgnoresEverythingBeforeTheStart(t *testing.T) {
	tests := []struct {
		name       string
		start, end []byte
		wire       string
		want       []string
	}{
		{"byte", framing.Byte('['), framing.Byte(']'), "noise]x[a]garbage between[b]", []string{"a", "b"}},
		{"string", framing.String("BEGIN"), framing.String("END"), "BEGBEGINxEND..BEGI..BEGINyEND", []string{"x", "y"}},
		{"overlapping prefix", framing.String("ab"), framing.String("."), "aaab1.", []string{"1"}},
		{"character", framing.Rune('«'), framing.Rune('»'), "\xc2\xc2«v»", []string{"v"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rw, _ := newDuplex([]byte(tt.wire))
			assert.Equal(t, tt.want, readAll(t, framing.Enclosed(tt.start, tt.end).NewFramer(rw)))

			rw = &duplex{Reader: iotest.OneByteReader(strings.NewReader(tt.wire)), Writer: io.Discard}
			assert.Equal(t, tt.want, readAll(t, framing.Enclosed(tt.start, tt.end).NewFramer(rw)))
		})
	}

	t.Run("garbage larger than the read buffer", func(t *testing.T) {
		wire := strings.Repeat("z", 100_000) + "[ok]"
		rw, _ := newDuplex([]byte(wire))
		assert.Equal(t, []string{"ok"}, readAll(t, framing.Enclosed(framing.Byte('['), framing.Byte(']')).NewFramer(rw)))
	})

	t.Run("start split across the read buffer boundary", func(t *testing.T) {
		wire := strings.Repeat("z", 4095) + "BEGINdataEND"
		rw, _ := newDuplex([]byte(wire))
		assert.Equal(t, []string{"data"}, readAll(t, framing.Enclosed(framing.String("BEGIN"), framing.String("END")).NewFramer(rw)))
	})

	t.Run("only garbage is a clean end", func(t *testing.T) {
		rw, _ := newDuplex([]byte("nothing to see"))
		_, err := framing.Enclosed(framing.Byte('['), framing.Byte(']')).NewFramer(rw).ReadFrame()
		assert.ErrorIs(t, err, io.EOF)
	})

	t.Run("start delimiter inside a frame is data", func(t *testing.T) {
		rw, _ := newDuplex([]byte("<a<b>"))
		assert.Equal(t, []string{"a<b"}, readAll(t, framing.Enclosed(framing.Byte('<'), framing.Byte('>')).NewFramer(rw)))
	})
}

func TestEnclosedErrors(t *testing.T) {
	t.Run("stream ends inside a frame", func(t *testing.T) {
		rw, _ := newDuplex([]byte("[partial"))
		_, err := framing.Enclosed(framing.Byte('['), framing.Byte(']')).NewFramer(rw).ReadFrame()
		assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})

	t.Run("payload containing the end delimiter is rejected", func(t *testing.T) {
		rw, out := newDuplex(nil)
		err := framing.Enclosed(framing.Byte('<'), framing.Byte('>')).NewFramer(rw).WriteFrame([]byte{0, 0, 0, '>'})
		assert.ErrorIs(t, err, framing.ErrRejected)
		assert.ErrorIs(t, err, framing.ErrDelimiterInPayload)
		assert.Zero(t, out.Len())
	})

	t.Run("binary payloads without the end delimiter", func(t *testing.T) {
		payload := []byte{0, 1, '<', 0xff, 0x00, '[', ']'}
		rw, out := newDuplex(nil)
		f := framing.Enclosed(framing.Byte('<'), framing.Byte('>')).NewFramer(rw)
		require.NoError(t, f.WriteFrame(payload))
		rw.Reader = bytes.NewReader(out.Bytes())
		got, err := f.ReadFrame()
		require.NoError(t, err)
		assert.Equal(t, payload, got)
	})

	t.Run("keeping delimiters requires them when writing", func(t *testing.T) {
		for name, frame := range map[string]string{
			"no delimiters": "abc",
			"no end":        "[abc",
			"no start":      "abc]",
			"too short":     "[",
			"end inside":    "[a]b]",
		} {
			t.Run(name, func(t *testing.T) {
				rw, out := newDuplex(nil)
				err := framing.Enclosed(framing.Byte('['), framing.Byte(']'), framing.KeepDelimiters()).NewFramer(rw).WriteFrame([]byte(frame))
				assert.ErrorIs(t, err, framing.ErrRejected)
				assert.Zero(t, out.Len())
			})
		}
	})

	t.Run("invalid setups", func(t *testing.T) {
		rw, _ := newDuplex(nil)
		for name, factory := range map[string]framing.Factory{
			"no start":         framing.Enclosed(nil, framing.Byte(']')),
			"no end":           framing.Enclosed(framing.Byte('['), nil),
			"no terminator":    framing.Terminated(nil),
			"nil escaping":     framing.Enclosed(framing.Byte('['), framing.Byte(']'), framing.WithEscaping(nil)),
			"nil escaping end": framing.Terminated(framing.Byte(']'), framing.WithEscaping(nil)),
		} {
			t.Run(name, func(t *testing.T) {
				f := factory.NewFramer(rw)
				_, err := f.ReadFrame()
				assert.Error(t, err)
				assert.Error(t, f.WriteFrame([]byte("x")))
			})
		}
	})

	t.Run("does not alias the delimiters given by the caller", func(t *testing.T) {
		start, end := []byte("["), []byte("]")
		factory := framing.Enclosed(start, end)
		start[0], end[0] = '!', '!'

		rw, _ := newDuplex([]byte("[a]"))
		got, err := factory.NewFramer(rw).ReadFrame()
		require.NoError(t, err)
		assert.Equal(t, "a", string(got))
	})
}

func TestTerminatedVariants(t *testing.T) {
	tests := []struct {
		name string
		end  []byte
		wire string
		bare []string
		kept []string
	}{
		{"byte", framing.Byte(0x03), "one\x03\x03two\x03", []string{"one", "", "two"}, []string{"one\x03", "\x03", "two\x03"}},
		{"character", framing.Rune('¶'), "a¶b¶", []string{"a", "b"}, []string{"a¶", "b¶"}},
		{"string", framing.String("\r\n"), "x\ry\r\n\r\nz\r\n", []string{"x\ry", "", "z"}, []string{"x\ry\r\n", "\r\n", "z\r\n"}},
		{"leading noise is part of the message", framing.String("END"), "  hiEND", []string{"  hi"}, []string{"  hiEND"}},
	}
	for _, tt := range tests {
		t.Run(tt.name+"/without terminator", func(t *testing.T) {
			rw, _ := newDuplex([]byte(tt.wire))
			assert.Equal(t, tt.bare, readAll(t, framing.Terminated(tt.end).NewFramer(rw)))
		})
		t.Run(tt.name+"/keeping terminator", func(t *testing.T) {
			rw, _ := newDuplex([]byte(tt.wire))
			assert.Equal(t, tt.kept, readAll(t, framing.Terminated(tt.end, framing.KeepDelimiters()).NewFramer(rw)))
		})
		t.Run(tt.name+"/writing", func(t *testing.T) {
			bare, outBare := newDuplex(nil)
			kept, outKept := newDuplex(nil)
			fb := framing.Terminated(tt.end).NewFramer(bare)
			fk := framing.Terminated(tt.end, framing.KeepDelimiters()).NewFramer(kept)
			for i := range tt.bare {
				require.NoError(t, fb.WriteFrame([]byte(tt.bare[i])))
				require.NoError(t, fk.WriteFrame([]byte(tt.kept[i])))
			}
			assert.Equal(t, tt.wire, outBare.String())
			assert.Equal(t, tt.wire, outKept.String())
		})
	}

	t.Run("keeping the terminator requires it when writing", func(t *testing.T) {
		rw, out := newDuplex(nil)
		err := framing.Terminated(framing.Byte('\n'), framing.KeepDelimiters()).NewFramer(rw).WriteFrame([]byte("no newline"))
		assert.ErrorIs(t, err, framing.ErrRejected)
		assert.ErrorIs(t, err, framing.ErrMissingDelimiters)
		assert.Zero(t, out.Len())
	})
}

type escapeByte byte

func (e escapeByte) Escape(payload []byte, d framing.Delimiters) ([]byte, error) {
	out := make([]byte, 0, len(payload))
	for _, b := range payload {
		if b == byte(e) || b == d.End[0] {
			out = append(out, byte(e))
		}
		out = append(out, b)
	}
	return out, nil
}

func (e escapeByte) ReadBody(r *framing.BodyReader, d framing.Delimiters) ([]byte, error) {
	var body []byte
	for {
		b, err := r.ReadByte()
		if err != nil {
			return nil, err
		}
		switch b {
		case byte(e):
			next, err := r.ReadByte()
			if err != nil {
				return nil, err
			}
			body = append(body, next)
		case d.End[0]:
			return body, nil
		default:
			body = append(body, b)
		}
	}
}

func TestCustomEscapeByte(t *testing.T) {
	payload := []byte{'a', '>', '\\', 0, 0, 0, '>', 'z'}
	rw, out := newDuplex(nil)
	f := framing.Enclosed(framing.Byte('<'), framing.Byte('>'), framing.WithEscaping(escapeByte('\\'))).NewFramer(rw)

	require.NoError(t, f.WriteFrame(payload))
	assert.Equal(t, `<a\>\\`+"\x00\x00\x00"+`\>z>`, out.String())

	rw.Reader = bytes.NewReader(out.Bytes())
	got, err := f.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, payload, got)
}

func TestCustomEscapeKeepingDelimiters(t *testing.T) {
	rw, out := newDuplex(nil)
	f := framing.Enclosed(framing.Byte('<'), framing.Byte('>'), framing.WithEscaping(escapeByte('\\')), framing.KeepDelimiters()).NewFramer(rw)

	require.NoError(t, f.WriteFrame([]byte("<a>b>")))
	assert.Equal(t, `<a\>b>`, out.String())

	rw.Reader = bytes.NewReader(out.Bytes())
	got, err := f.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, "<a>b>", string(got))
}

type doubling struct{}

func (doubling) Escape(payload []byte, d framing.Delimiters) ([]byte, error) {
	return bytes.ReplaceAll(payload, d.End, append(bytes.Clone(d.End), d.End...)), nil
}

func (doubling) ReadBody(r *framing.BodyReader, d framing.Delimiters) ([]byte, error) {
	end := d.End[0]
	var body []byte
	for {
		b, err := r.ReadByte()
		if err != nil {
			return nil, err
		}
		if b != end {
			body = append(body, b)
			continue
		}
		next, err := r.Peek(1)
		if errors.Is(err, io.EOF) || (err == nil && next[0] != end) {
			return body, nil
		}
		if err != nil {
			return nil, err
		}
		_, _ = r.ReadByte()
		body = append(body, end)
	}
}

func TestCustomDoublingEscape(t *testing.T) {
	enclosed := framing.Enclosed(framing.Byte('['), framing.Byte(']'), framing.WithEscaping(doubling{}))

	t.Run("round trip", func(t *testing.T) {
		rw, out := newDuplex(nil)
		f := enclosed.NewFramer(rw)

		require.NoError(t, f.WriteFrame([]byte("a]b]]c")))
		require.NoError(t, f.WriteFrame([]byte("]")))
		assert.Equal(t, "[a]]b]]]]c][]]]", out.String())

		rw.Reader = bytes.NewReader(out.Bytes())
		assert.Equal(t, []string{"a]b]]c", "]"}, readAll(t, f))
	})

	t.Run("the end of a frame is only known when the next byte arrives", func(t *testing.T) {
		pr, pw := io.Pipe()
		defer pr.Close()
		f := enclosed.NewFramer(&duplex{Reader: pr, Writer: io.Discard})

		got := make(chan string, 1)
		go func() {
			frame, err := f.ReadFrame()
			if err != nil {
				got <- err.Error()
				return
			}
			got <- string(frame)
		}()
		go pw.Write([]byte("[a]"))

		select {
		case <-got:
			t.Fatal("frame ended before the byte after the delimiter was seen")
		case <-time.After(50 * time.Millisecond):
		}
		go pw.Write([]byte("[b]"))
		select {
		case frame := <-got:
			assert.Equal(t, "a", frame)
		case <-time.After(5 * time.Second):
			t.Fatal("frame did not end")
		}
		pw.Close()
	})
}
