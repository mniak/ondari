package framing_test

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/mniak/ondari/framing"
)

const fuzzMaxSize = 512

var fuzzHeaders = []struct {
	header framing.Header
	max    int
}{
	{framing.Uint8, 0xFF},
	{framing.Uint16BE, 0xFFFF},
	{framing.Uint16LE, 0xFFFF},
}

func readFrames(t *testing.T, f framing.Framer, maxFrames int) [][]byte {
	t.Helper()
	var frames [][]byte
	for range maxFrames {
		frame, err := f.ReadFrame()
		if err != nil {
			return frames
		}
		frames = append(frames, frame)
	}
	return frames
}

func FuzzLengthPrefixRead(f *testing.F) {
	f.Add(uint8(0), []byte{3, 'a', 'b', 'c'})
	f.Add(uint8(1), []byte{0, 2, 'h', 'i', 0, 0, 0, 5, 'w', 'o', 'r', 'l', 'd'})
	f.Add(uint8(2), []byte{5, 0, 'x'})
	f.Add(uint8(1), []byte{0xFF, 0xFF})
	f.Fuzz(func(t *testing.T, choice uint8, wire []byte) {
		h := fuzzHeaders[int(choice)%len(fuzzHeaders)]
		rw, _ := newDuplex(wire)
		frames := readFrames(t, framing.LengthPrefix(h.header).NewFramer(rw), len(wire)+1)

		var rewritten bytes.Buffer
		writer := framing.LengthPrefix(h.header).NewFramer(&duplex{Reader: bytes.NewReader(nil), Writer: &rewritten})
		for _, frame := range frames {
			if len(frame) > h.max {
				t.Fatalf("frame of %d bytes read with a header limited to %d", len(frame), h.max)
			}
			if err := writer.WriteFrame(frame); err != nil {
				t.Fatalf("rewriting a frame read: %v", err)
			}
		}
		if !bytes.HasPrefix(wire, rewritten.Bytes()) {
			t.Fatalf("frames read do not encode back to the start of the wire\nwire:      %x\nrewritten: %x", wire, rewritten.Bytes())
		}
	})
}

func FuzzLengthPrefixRoundTrip(f *testing.F) {
	f.Add(uint8(0), []byte("abc"))
	f.Add(uint8(1), []byte{})
	f.Add(uint8(2), bytes.Repeat([]byte{'x'}, 300))
	f.Fuzz(func(t *testing.T, choice uint8, payload []byte) {
		h := fuzzHeaders[int(choice)%len(fuzzHeaders)]
		var wire bytes.Buffer
		w := framing.LengthPrefix(h.header).NewFramer(&duplex{Reader: bytes.NewReader(nil), Writer: &wire})
		err := w.WriteFrame(payload)
		if len(payload) > h.max {
			if !errors.Is(err, framing.ErrRejected) || !errors.Is(err, framing.ErrLengthOverflow) {
				t.Fatalf("payload of %d bytes: expected a rejected length overflow, got %v", len(payload), err)
			}
			if wire.Len() != 0 {
				t.Fatalf("rejected frame wrote %d bytes", wire.Len())
			}
			return
		}
		if err != nil {
			t.Fatalf("write: %v", err)
		}
		rw, _ := newDuplex(wire.Bytes())
		r := framing.LengthPrefix(h.header).NewFramer(rw)
		got, err := r.ReadFrame()
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("read %x, wrote %x", got, payload)
		}
		if _, err := r.ReadFrame(); !errors.Is(err, io.EOF) {
			t.Fatalf("expected io.EOF after the only frame, got %v", err)
		}
	})
}

func delimitedFactory(enclosed bool, start, end []byte, opts ...framing.DelimiterOption) framing.Factory {
	if enclosed {
		return framing.Enclosed(start, end, opts...)
	}
	return framing.Terminated(end, opts...)
}

func FuzzDelimitedRead(f *testing.F) {
	f.Add(false, []byte{}, []byte("\n"), []byte("a\nbc\n\n"))
	f.Add(false, []byte{}, []byte("\r\n"), []byte("a\r\r\nb\r\n"))
	f.Add(true, []byte{0x02}, []byte{0x03}, []byte("junk\x02a\x03\x02\x03"))
	f.Add(true, []byte("<<"), []byte(">>"), []byte("<<<a>>><<b>"))
	f.Add(false, []byte{}, []byte("aba"), []byte("ababa"))
	f.Fuzz(func(t *testing.T, enclosed bool, start, end, wire []byte) {
		if len(end) == 0 || (enclosed && len(start) == 0) {
			t.Skip()
		}
		for _, keep := range []bool{false, true} {
			opts := []framing.DelimiterOption{framing.MaxSize(fuzzMaxSize)}
			if keep {
				opts = append(opts, framing.KeepDelimiters())
			}
			rw, _ := newDuplex(wire)
			frames := readFrames(t, delimitedFactory(enclosed, start, end, opts...).NewFramer(rw), len(wire)+1)
			for _, frame := range frames {
				payload := frame
				if keep {
					if !bytes.HasSuffix(frame, end) || (enclosed && !bytes.HasPrefix(frame, start)) {
						t.Fatalf("frame %q does not carry its delimiters %q %q", frame, start, end)
					}
					if enclosed {
						payload = payload[len(start):]
					}
					payload = payload[:len(payload)-len(end)]
				}
				if len(payload) > fuzzMaxSize {
					t.Fatalf("payload of %d bytes read with a maximum size of %d", len(payload), fuzzMaxSize)
				}
				if bytes.Index(append(bytes.Clone(payload), end...), end) != len(payload) {
					t.Fatalf("payload %q read past the first end delimiter %q", payload, end)
				}
			}
		}
	})
}

func FuzzDelimitedRoundTrip(f *testing.F) {
	f.Add(false, []byte{}, []byte("\n"), []byte{}, []byte("hello"))
	f.Add(true, []byte{0x02}, []byte{0x03}, []byte("noise"), []byte("hello"))
	f.Add(true, []byte("{"), []byte("]]"), []byte{}, []byte("a]"))
	f.Add(false, []byte{}, []byte("aba"), []byte{}, []byte("xab"))
	f.Fuzz(func(t *testing.T, enclosed bool, start, end, noise, payload []byte) {
		if len(end) == 0 || (enclosed && len(start) == 0) {
			t.Skip()
		}
		factory := delimitedFactory(enclosed, start, end, framing.MaxSize(fuzzMaxSize))
		var wire bytes.Buffer
		w := factory.NewFramer(&duplex{Reader: bytes.NewReader(nil), Writer: &wire})
		if err := w.WriteFrame(payload); err != nil {
			if !errors.Is(err, framing.ErrRejected) {
				t.Fatalf("write failed without being rejected: %v", err)
			}
			if wire.Len() != 0 {
				t.Fatalf("rejected frame wrote %d bytes", wire.Len())
			}
			return
		}

		input := wire.Bytes()
		if enclosed {
			withNoise := append(bytes.Clone(noise), start...)
			if bytes.Index(withNoise, start) == len(noise) {
				input = append(bytes.Clone(noise), input...)
			}
		}
		rw, _ := newDuplex(input)
		r := factory.NewFramer(rw)
		got, err := r.ReadFrame()
		if err != nil {
			t.Fatalf("read %q: %v", input, err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("read %q, wrote %q", got, payload)
		}
		if _, err := r.ReadFrame(); !errors.Is(err, io.EOF) {
			t.Fatalf("expected io.EOF after the only frame, got %v", err)
		}
	})
}

func FuzzPrefixedRead(f *testing.F) {
	f.Add(uint8(2), []byte("AB\x02hi\x03CD\x02\x03"))
	f.Add(uint8(1), []byte("A"))
	f.Fuzz(func(t *testing.T, size uint8, wire []byte) {
		n := int(size%8) + 1
		factory := framing.Prefixed(n, framing.Enclosed(framing.Byte(0x02), framing.Byte(0x03), framing.MaxSize(fuzzMaxSize)))
		rw, _ := newDuplex(wire)
		for _, frame := range readFrames(t, factory.NewFramer(rw), len(wire)+1) {
			if len(frame) < n {
				t.Fatalf("frame %q is shorter than its prefix of %d bytes", frame, n)
			}
		}
	})
}

func FuzzPrefixedRoundTrip(f *testing.F) {
	f.Add(uint8(2), []byte("ABhello"))
	f.Add(uint8(4), []byte("abc"))
	f.Add(uint8(1), []byte("T\x03"))
	f.Fuzz(func(t *testing.T, size uint8, frame []byte) {
		n := int(size%8) + 1
		factory := framing.Prefixed(n, framing.Enclosed(framing.Byte(0x02), framing.Byte(0x03)))
		var wire bytes.Buffer
		w := factory.NewFramer(&duplex{Reader: bytes.NewReader(nil), Writer: &wire})
		if err := w.WriteFrame(frame); err != nil {
			if !errors.Is(err, framing.ErrRejected) {
				t.Fatalf("write failed without being rejected: %v", err)
			}
			if wire.Len() != 0 {
				t.Fatalf("rejected frame wrote %d bytes", wire.Len())
			}
			return
		}
		rw, _ := newDuplex(wire.Bytes())
		got, err := factory.NewFramer(rw).ReadFrame()
		if err != nil {
			t.Fatalf("read %q: %v", wire.Bytes(), err)
		}
		if !bytes.Equal(got, frame) {
			t.Fatalf("read %q, wrote %q", got, frame)
		}
	})
}

func FuzzFixedRead(f *testing.F) {
	f.Add(uint8(3), []byte("abcdefg"))
	f.Fuzz(func(t *testing.T, size uint8, wire []byte) {
		n := int(size%16) + 1
		rw, _ := newDuplex(wire)
		frames := readFrames(t, framing.Fixed(n).NewFramer(rw), len(wire)+1)
		if len(frames) != len(wire)/n {
			t.Fatalf("read %d frames of %d bytes from %d bytes", len(frames), n, len(wire))
		}
		if got := bytes.Join(frames, nil); !bytes.Equal(got, wire[:len(got)]) {
			t.Fatalf("frames %q are not the start of the wire %q", got, wire)
		}
	})
}
