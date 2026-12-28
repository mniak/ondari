package main

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseFraming(t *testing.T) {
	for _, in := range []string{
		"lp1", "lp2be", "lp2le", "line", "crlf", "stx-etx", "raw",
		`term:\x03`, `term:\r\n`, `term:END`, `term:\,`,
		`enclosed:\x02,\x03`, `enclosed:<msg>,</msg>`, `enclosed:\,,\,`,
		"fixed:1", "fixed:128",
	} {
		t.Run(in, func(t *testing.T) {
			f, err := ParseFraming(in)
			require.NoError(t, err)
			assert.NotNil(t, f)
		})
	}
}

func TestParseFramingLengthPrefixWire(t *testing.T) {
	for _, tt := range []struct {
		name string
		wire []byte
	}{
		{"lp1", []byte{3, 'a', 'b', 'c'}},
		{"lp2be", []byte{0, 3, 'a', 'b', 'c'}},
		{"lp2le", []byte{3, 0, 'a', 'b', 'c'}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			factory, err := ParseFraming(tt.name)
			require.NoError(t, err)
			var output bytes.Buffer
			require.NoError(t, factory.NewFramer(&output).WriteFrame([]byte("abc")))
			assert.Equal(t, tt.wire, output.Bytes())

			payload, err := factory.NewFramer(bytes.NewBuffer(tt.wire)).ReadFrame()
			require.NoError(t, err)
			assert.Equal(t, []byte("abc"), payload)
		})
	}
}

func TestParseFramingErrors(t *testing.T) {
	for _, in := range []string{
		"", "lp2", "lp3", "foo", "foo:bar",
		"term:", `term:\q`, `term:\`,
		"enclosed:", "enclosed:a", "enclosed:a,b,c", "enclosed:,b", "enclosed:a,", `enclosed:a\,b`,
		"fixed:", "fixed:0", "fixed:-1", "fixed:x",
	} {
		t.Run(in, func(t *testing.T) {
			_, err := ParseFraming(in)
			assert.Error(t, err)
		})
	}
}

func TestMuxFlag(t *testing.T) {
	m := NewMuxFlag()
	assert.Equal(t, "sequential", m.String())
	require.NoError(t, m.Set("tag:4"))
	assert.Equal(t, "tag:4", m.String())
	require.NoError(t, m.Set("sequential"))
	for _, in := range []string{"", "tag:", "tag:0", "tag:x", "pipelined"} {
		assert.Error(t, m.Set(in), in)
	}
}
