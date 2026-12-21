package mux

import (
	"fmt"
)

func IDPrefix(size int) Strategy {
	if size < 1 {
		return invalid{fmt.Errorf("mux: id prefix size must be positive, got %d", size)}
	}
	return Tagged(Prefix(size), SequentialIDs(size))
}

func IDPrefixRandom(size int) Strategy {
	if size < 1 {
		return invalid{fmt.Errorf("mux: id prefix size must be positive, got %d", size)}
	}
	return Tagged(Prefix(size), RandomIDs(size))
}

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
