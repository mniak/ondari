package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseFraming(t *testing.T) {
	for _, in := range []string{
		"lp1", "lp2", "lp2le", "line", "crlf", "stx-etx", "raw",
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

func TestParseFramingErrors(t *testing.T) {
	for _, in := range []string{
		"", "lp3", "foo", "foo:bar",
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
