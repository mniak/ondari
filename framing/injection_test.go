package framing_test

import (
	"bytes"
	"testing"

	"github.com/mniak/ondari/framing"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRejectStopsPayloadsThatWouldMoveTheFrameBoundary(t *testing.T) {
	tests := []struct {
		name    string
		end     string
		payload string
	}{
		{"contains the terminator", "]]", "a]]b"},
		{"ends with the start of the terminator", "]]", "a]"},
		{"ends with a longer start of the terminator", "ENDE", "xEND"},
		{"repeated byte terminator", "\r\n\r\n", "a\r\n\r\n\r"},
		{"terminator that overlaps itself", "aba", "xab"},
	}
	for _, tt := range tests {
		for name, factory := range map[string]framing.Factory{
			"terminated": framing.Terminated(framing.String(tt.end)),
			"enclosed":   framing.Enclosed(framing.Byte('{'), framing.String(tt.end)),
		} {
			t.Run(tt.name+"/"+name, func(t *testing.T) {
				rw, out := newDuplex(nil)
				err := factory.NewFramer(rw).WriteFrame([]byte(tt.payload))
				assert.ErrorIs(t, err, framing.ErrRejected)
				assert.ErrorIs(t, err, framing.ErrDelimiterInPayload)
				assert.Zero(t, out.Len())
			})
		}
	}
}

func TestRejectKeepsAcceptingPayloadsThatCannotMoveTheBoundary(t *testing.T) {
	tests := []struct {
		end     string
		payload string
	}{
		{"]]", "a]b"},
		{"]]", "]a"},
		{"END", "ENxD"},
		{"aba", "xb"},
		{"\r\n", "a\rb\nc"},
		{"END", "xEN"},
		{"\r\n\r\n", "a\r\n\r"},
	}
	for _, tt := range tests {
		t.Run(tt.end+"/"+tt.payload, func(t *testing.T) {
			rw, out := newDuplex(nil)
			f := framing.Terminated(framing.String(tt.end)).NewFramer(rw)
			require.NoError(t, f.WriteFrame([]byte(tt.payload)))
			require.NoError(t, f.WriteFrame([]byte("next")))

			rw.Reader = bytes.NewReader(out.Bytes())
			assert.Equal(t, []string{tt.payload, "next"}, readAll(t, f))
		})
	}
}

func TestPayloadsCannotInjectFrames(t *testing.T) {
	attacker := []string{"a]", "x]]{evil]]", "]", "]]", "{"}
	for _, factory := range []framing.Factory{
		framing.Terminated(framing.String("]]")),
		framing.Enclosed(framing.Byte('{'), framing.String("]]")),
	} {
		rw, out := newDuplex(nil)
		f := factory.NewFramer(rw)
		var sent []string
		for _, payload := range attacker {
			if f.WriteFrame([]byte(payload)) == nil {
				sent = append(sent, payload)
			}
		}
		require.NoError(t, f.WriteFrame([]byte("trusted")))
		sent = append(sent, "trusted")

		rw.Reader = bytes.NewReader(out.Bytes())
		assert.Equal(t, sent, readAll(t, f))
	}
}
