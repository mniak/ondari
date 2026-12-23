package main

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

func escapeAll(b []byte) string {
	var s strings.Builder
	for _, c := range b {
		switch {
		case c == '\\' || c == ',':
			s.WriteByte('\\')
			s.WriteByte(c)
		case c >= 0x20 && c < 0x7F:
			s.WriteByte(c)
		default:
			fmt.Fprintf(&s, `\x%02x`, c)
		}
	}
	return s.String()
}

func FuzzUnescape(f *testing.F) {
	for _, seed := range []string{"", "abc", `\n\r\t`, `\\\,`, `\x02\xff`, `\`, `\x0`, `\q`, `a,b\,c`} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, s string) {
		unescaped, err := Unescape(s)
		parts, splitErr := SplitEscaped(s)
		if (err == nil) != (splitErr == nil) {
			t.Fatalf("Unescape and SplitEscaped disagree on %q: %v, %v", s, err, splitErr)
		}
		if err != nil {
			return
		}
		if len(unescaped) > len(s) {
			t.Fatalf("unescaped %q into %d bytes, more than its %d", s, len(unescaped), len(s))
		}
		if want := strings.Count(s, ",") + 1; len(parts) > want {
			t.Fatalf("split %q into %d parts, at most %d expected", s, len(parts), want)
		}
	})
}

func FuzzEscapeRoundTrip(f *testing.F) {
	f.Add([]byte("hello"), []byte("world"))
	f.Add([]byte{0x02, ',', '\\'}, []byte{0x03, 0xFF})
	f.Fuzz(func(t *testing.T, a, b []byte) {
		got, err := Unescape(escapeAll(a))
		if err != nil {
			t.Fatalf("unescape %q: %v", escapeAll(a), err)
		}
		if !bytes.Equal(got, a) {
			t.Fatalf("unescaped %q, escaped %q", got, a)
		}
		parts, err := SplitEscaped(escapeAll(a) + "," + escapeAll(b))
		if err != nil {
			t.Fatalf("split: %v", err)
		}
		if len(parts) != 2 || !bytes.Equal(parts[0], a) || !bytes.Equal(parts[1], b) {
			t.Fatalf("split into %q, expected %q and %q", parts, a, b)
		}
	})
}

func FuzzParseFraming(f *testing.F) {
	for _, seed := range FramingNames {
		f.Add(seed)
	}
	for _, seed := range []string{`term:\r\n`, `enclosed:\x02,\x03`, `enclosed:a\,b,c`, "fixed:8", "fixed:-1", "enclosed:,"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, s string) {
		factory, err := ParseFraming(s)
		if (err == nil) != (factory != nil) {
			t.Fatalf("ParseFraming(%q) returned factory %v and error %v", s, factory, err)
		}
	})
}

func FuzzHexLineRoundTrip(f *testing.F) {
	f.Add([]byte{0x00, 0x01, 0xAB})
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, payload []byte) {
		line := FormatResponse(payload, true)
		got, err := EncodeLine(line, true)
		if err != nil {
			t.Fatalf("encode %q: %v", line, err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("encoded %x, formatted %x", got, payload)
		}
	})
}
