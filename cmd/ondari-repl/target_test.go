package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseTarget(t *testing.T) {
	tests := []struct {
		in   string
		want Target
	}{
		{"tcp:10.0.0.1:8080", Target{Transport: TransportTCP, Address: "10.0.0.1:8080"}},
		{"tcp:[::1]:8080", Target{Transport: TransportTCP, Address: "[::1]:8080"}},
		{"tls:example.com:443", Target{Transport: TransportTLS, Address: "example.com:443"}},
		{"unix:/tmp/x.sock", Target{Transport: TransportUnix, Address: "/tmp/x.sock"}},
		{"serial:/dev/ttyUSB0", Target{Transport: TransportSerial, Address: "/dev/ttyUSB0"}},
		{"serial:COM3", Target{Transport: TransportSerial, Address: "COM3"}},
		{"ws://localhost:8080/path", Target{Transport: TransportWebSocket, Address: "ws://localhost:8080/path"}},
		{"wss://example.com/x", Target{Transport: TransportWebSocket, Address: "wss://example.com/x"}},
		{"exec:./server", Target{Transport: TransportExec, Address: "./server", Args: []string{}}},
		{`exec:./server --config "my file.yaml" --verbose`, Target{Transport: TransportExec, Address: "./server", Args: []string{"--config", "my file.yaml", "--verbose"}}},
		{`exec:cmd 'a b' c\ d`, Target{Transport: TransportExec, Address: "cmd", Args: []string{"a b", "c d"}}},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			got, err := ParseTarget(tt.in)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestParseTargetErrors(t *testing.T) {
	for _, in := range []string{
		"", "localhost:8080x", "foo:bar", "tcp:", "tcp:host", "tls:host",
		"unix:", "serial:", "ws://", "exec:", "exec:   ", `exec:cmd "unclosed`, `exec:cmd \`,
	} {
		t.Run(in, func(t *testing.T) {
			_, err := ParseTarget(in)
			assert.Error(t, err)
		})
	}
}

func TestOpenerOptionErrors(t *testing.T) {
	valid := TransportOptions{Baud: 9600, DataBits: 8, Parity: "none", StopBits: "1"}
	tests := []struct {
		name   string
		target string
		modify func(*TransportOptions)
	}{
		{"cert without key", "tls:h:1", func(o *TransportOptions) { o.TLSCert = "c.pem" }},
		{"tls min", "tls:h:1", func(o *TransportOptions) { o.TLSMin = "1.1" }},
		{"baud", "serial:/dev/x", func(o *TransportOptions) { o.Baud = 0 }},
		{"data bits", "serial:/dev/x", func(o *TransportOptions) { o.DataBits = 9 }},
		{"parity", "serial:/dev/x", func(o *TransportOptions) { o.Parity = "x" }},
		{"stop bits", "serial:/dev/x", func(o *TransportOptions) { o.StopBits = "3" }},
		{"header", "ws://h/", func(o *TransportOptions) { o.Headers = []string{"nocolon"} }},
		{"command not found", "exec:./does-not-exist-anywhere", func(*TransportOptions) {}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			target, err := ParseTarget(tt.target)
			require.NoError(t, err)
			opts := valid
			tt.modify(&opts)
			_, err = target.Opener(opts)
			assert.Error(t, err)
		})
	}
}

func TestOpener(t *testing.T) {
	opts := TransportOptions{
		Baud: 9600, DataBits: 8, Parity: "even", StopBits: "2",
		TLSCert: "c.pem", TLSKey: "k.pem", TLSMin: "1.3", TLSInsecure: true,
		Headers: []string{"Authorization: Bearer x"}, Subprotocols: []string{"p"},
	}
	for _, in := range []string{"tcp:h:1", "tls:h:1", "unix:/x", "serial:/dev/x", "ws://h/", "exec:go version"} {
		t.Run(in, func(t *testing.T) {
			target, err := ParseTarget(in)
			require.NoError(t, err)
			opener, err := target.Opener(opts)
			require.NoError(t, err)
			assert.NotNil(t, opener)
		})
	}
}
