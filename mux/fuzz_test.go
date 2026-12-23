package mux_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/mniak/ondari/mux"
)

func FuzzPrefixUnwrap(f *testing.F) {
	f.Add(uint8(4), []byte("0001hello"))
	f.Add(uint8(2), []byte("a"))
	f.Add(uint8(1), []byte{})
	f.Fuzz(func(t *testing.T, size uint8, frame []byte) {
		n := int(size%16) + 1
		tagger := mux.Prefix(n)
		tag, payload, err := tagger.Unwrap(frame)
		if len(frame) < n {
			if !errors.Is(err, mux.ErrShortFrame) {
				t.Fatalf("frame of %d bytes with a %d byte tag: expected ErrShortFrame, got %v", len(frame), n, err)
			}
			return
		}
		if err != nil {
			t.Fatalf("unwrap: %v", err)
		}
		if len(tag) != n {
			t.Fatalf("tag %q is not %d bytes long", tag, n)
		}
		wrapped, err := tagger.Wrap(tag, payload)
		if err != nil {
			t.Fatalf("wrap: %v", err)
		}
		if !bytes.Equal(wrapped, frame) {
			t.Fatalf("wrapped %q, unwrapped %q", wrapped, frame)
		}
	})
}
