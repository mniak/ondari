package framing_test

import (
	"bytes"
	"io"
	"sync"
	"testing"

	"github.com/mniak/ondari/framing"
)

func BenchmarkUncontendedMutex(b *testing.B) {
	var mu sync.Mutex
	for b.Loop() {
		mu.Lock()
		mu.Unlock()
	}
}

type repeatReader struct {
	data []byte
	pos  int
}

func (r *repeatReader) Read(p []byte) (int, error) {
	n := 0
	for n < len(p) {
		c := copy(p[n:], r.data[r.pos:])
		n += c
		r.pos = (r.pos + c) % len(r.data)
	}
	return n, nil
}

func benchmarkFraming(b *testing.B, factory framing.Factory, payload []byte) {
	var wire bytes.Buffer
	if err := factory.NewFramer(&duplex{Reader: bytes.NewReader(nil), Writer: &wire}).WriteFrame(payload); err != nil {
		b.Fatal(err)
	}

	b.Run("write", func(b *testing.B) {
		f := factory.NewFramer(&duplex{Reader: bytes.NewReader(nil), Writer: io.Discard})
		b.ReportAllocs()
		for b.Loop() {
			if err := f.WriteFrame(payload); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("read", func(b *testing.B) {
		f := factory.NewFramer(&duplex{Reader: &repeatReader{data: wire.Bytes()}, Writer: io.Discard})
		b.ReportAllocs()
		for b.Loop() {
			if _, err := f.ReadFrame(); err != nil {
				b.Fatal(err)
			}
		}
	})
}

var benchPayload = bytes.Repeat([]byte("x"), 64)

func BenchmarkLengthPrefix(b *testing.B) {
	benchmarkFraming(b, framing.LengthPrefix(framing.Uint16BE), benchPayload)
}

func BenchmarkTerminated(b *testing.B) {
	benchmarkFraming(b, framing.Terminated(framing.Byte('\n')), benchPayload)
}

func BenchmarkEnclosed(b *testing.B) {
	benchmarkFraming(b, framing.Enclosed(framing.Byte('<'), framing.Byte('>')), benchPayload)
}

func BenchmarkPrefixedEnclosed(b *testing.B) {
	benchmarkFraming(b, framing.Prefixed(4, framing.Enclosed(framing.Byte('<'), framing.Byte('>'))), benchPayload)
}

func BenchmarkObservedLengthPrefix(b *testing.B) {
	benchmarkFraming(b, framing.Observe(framing.LengthPrefix(framing.Uint16BE), framing.ObserverFunc(func(framing.Direction, []byte) {})), benchPayload)
}
