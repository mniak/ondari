package mux

import (
	"fmt"
)

// IDPrefix returns a tagged strategy that puts a size-byte big-endian
// counter in front of every payload. It is Tagged(Prefix(size),
// SequentialIDs(size)). If size is less than 1, the strategy's Requester
// and Responder methods return an error.
func IDPrefix(size int) Strategy {
	if size < 1 {
		return invalid{fmt.Errorf("mux: id prefix size must be positive, got %d", size)}
	}
	return Tagged(Prefix(size), SequentialIDs(size))
}

// IDPrefixRandom returns a tagged strategy that puts size random bytes in
// front of every payload. It is Tagged(Prefix(size), RandomIDs(size)). If
// size is less than 1, the strategy's Requester and Responder methods
// return an error.
func IDPrefixRandom(size int) Strategy {
	if size < 1 {
		return invalid{fmt.Errorf("mux: id prefix size must be positive, got %d", size)}
	}
	return Tagged(Prefix(size), RandomIDs(size))
}

// Prefix returns a [Tagger] that places a size-byte id in front of the
// payload. Wrap fails if the id is not exactly size bytes long. Unwrap
// splits off the first size bytes as the id, and fails with an error
// wrapping [ErrShortFrame] if the frame is shorter, or with an error if
// size is less than 1. The returned Tagger is stateless and safe for
// concurrent use.
func Prefix(size int) Tagger {
	return prefixTagger{size: size}
}

type prefixTagger struct {
	size int
}

func (t prefixTagger) Wrap(id string, payload []byte) ([]byte, error) {
	if len(id) != t.size {
		return nil, fmt.Errorf("mux: id has %d bytes, the prefix needs %d", len(id), t.size)
	}
	out := make([]byte, 0, len(id)+len(payload))
	out = append(out, id...)
	return append(out, payload...), nil
}

func (t prefixTagger) Unwrap(frame []byte) (string, []byte, error) {
	if t.size < 1 {
		return "", nil, fmt.Errorf("mux: id prefix size must be positive, got %d", t.size)
	}
	if len(frame) < t.size {
		return "", nil, fmt.Errorf("%w: %d bytes, need %d", ErrShortFrame, len(frame), t.size)
	}
	return string(frame[:t.size]), frame[t.size:], nil
}
