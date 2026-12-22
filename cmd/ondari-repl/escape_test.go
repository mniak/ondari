package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUnescape(t *testing.T) {
	tests := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"abc", "abc"},
		{`\n\r\t`, "\n\r\t"},
		{`\\`, `\`},
		{`\,`, ","},
		{`a,b`, "a,b"},
		{`\x02\xff\xFF`, "\x02\xff\xff"},
		{`\x2c`, ","},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			got, err := Unescape(tt.in)
			require.NoError(t, err)
			assert.Equal(t, []byte(tt.want), got)
		})
	}
}

func TestUnescapeErrors(t *testing.T) {
	for _, in := range []string{`\`, `ab\`, `\q`, `\x`, `\x0`, `\xzz`, `\x+1`} {
		t.Run(in, func(t *testing.T) {
			_, err := Unescape(in)
			assert.Error(t, err)
		})
	}
}

func TestSplitEscaped(t *testing.T) {
	tests := []struct {
		in   string
		want []string
	}{
		{`a,b`, []string{"a", "b"}},
		{`\,,\,`, []string{",", ","}},
		{`a\,b,end`, []string{"a,b", "end"}},
		{`\x2c,x`, []string{",", "x"}},
		{`\\,x`, []string{`\`, "x"}},
		{`\\\,,x`, []string{`\,`, "x"}},
		{`abc`, []string{"abc"}},
		{`a,b,c`, []string{"a", "b", "c"}},
		{`,`, []string{"", ""}},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			got, err := SplitEscaped(tt.in)
			require.NoError(t, err)
			want := make([][]byte, len(tt.want))
			for i, w := range tt.want {
				want[i] = []byte(w)
			}
			assert.Equal(t, want, got)
		})
	}
}
