package main

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
)

// FramingNames lists the values accepted by [FramingFlag], for help and
// completion.
var FramingNames = []string{"lp1", "lp2be", "lp2le", "line", "crlf", "stx-etx", "term:", "enclosed:", "fixed:", "raw"}

// RawBufferSize is the buffer size of the raw framing.
const RawBufferSize = 4096

// FramingFlag is the value of --framing.
type FramingFlag struct {
	value   string
	Factory framing.Factory
}

func (f *FramingFlag) String() string { return f.value }

func (f *FramingFlag) Type() string { return "framing" }

func (f *FramingFlag) Set(s string) error {
	factory, err := ParseFraming(s)
	if err != nil {
		return err
	}
	f.value = s
	f.Factory = factory
	return nil
}

// ParseFraming turns a --framing value into a framing factory.
func ParseFraming(s string) (framing.Factory, error) {
	switch s {
	case "lp1":
		return framing.LengthPrefix(framing.Uint8), nil
	case "lp2":
		return nil, errors.New("framing \"lp2\" requires an explicit byte order: use lp2be (big endian) or lp2le (little endian)")
	case "lp2be":
		return framing.LengthPrefix(framing.Uint16BE), nil
	case "lp2le":
		return framing.LengthPrefix(framing.Uint16LE), nil
	case "line":
		return framing.Terminated(framing.Byte('\n')), nil
	case "crlf":
		return framing.Terminated(framing.String("\r\n")), nil
	case "stx-etx":
		return framing.Enclosed(framing.Byte(0x02), framing.Byte(0x03)), nil
	case "raw":
		return framing.Raw(RawBufferSize), nil
	}
	kind, arg, found := strings.Cut(s, ":")
	if !found {
		return nil, fmt.Errorf("unknown framing %q, expected one of %s", s, strings.Join(FramingNames, ", "))
	}
	switch kind {
	case "term":
		end, err := Unescape(arg)
		if err != nil {
			return nil, fmt.Errorf("framing %q: %w", s, err)
		}
		if len(end) == 0 {
			return nil, fmt.Errorf("framing %q: empty terminator", s)
		}
		return framing.Terminated(end), nil
	case "enclosed":
		parts, err := SplitEscaped(arg)
		if err != nil {
			return nil, fmt.Errorf("framing %q: %w", s, err)
		}
		if len(parts) != 2 {
			return nil, fmt.Errorf("framing %q: expected START,END with exactly one unescaped comma", s)
		}
		if len(parts[0]) == 0 || len(parts[1]) == 0 {
			return nil, fmt.Errorf("framing %q: empty delimiter", s)
		}
		return framing.Enclosed(parts[0], parts[1]), nil
	case "fixed":
		n, err := strconv.Atoi(arg)
		if err != nil || n < 1 {
			return nil, fmt.Errorf("framing %q: size must be a positive integer", s)
		}
		return framing.Fixed(n), nil
	}
	return nil, fmt.Errorf("unknown framing %q, expected one of %s", s, strings.Join(FramingNames, ", "))
}

// MuxFlag is the value of --mux.
type MuxFlag struct {
	value    string
	Strategy mux.Strategy
}

// NewMuxFlag returns a --mux value set to sequential.
func NewMuxFlag() *MuxFlag {
	return &MuxFlag{value: "sequential", Strategy: mux.Sequential()}
}

func (m *MuxFlag) String() string { return m.value }

func (m *MuxFlag) Type() string { return "mux" }

func (m *MuxFlag) Set(s string) error {
	if s == "sequential" {
		m.value, m.Strategy = s, mux.Sequential()
		return nil
	}
	size, found := strings.CutPrefix(s, "tag:")
	if !found {
		return errors.New("expected sequential or tag:N")
	}
	n, err := strconv.Atoi(size)
	if err != nil || n < 1 {
		return fmt.Errorf("mux %q: tag size must be a positive integer", s)
	}
	m.value, m.Strategy = s, mux.TagPrefix(n)
	return nil
}
