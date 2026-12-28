package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
	"github.com/mniak/ondari/transport/tcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func execute(args []string, input string) (string, string, error) {
	cmd := NewCommand()
	var out, errOut bytes.Buffer
	cmd.SetArgs(args)
	cmd.SetIn(strings.NewReader(input))
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	err := cmd.ExecuteContext(context.Background())
	return out.String(), errOut.String(), err
}

func TestCommandShowsVersionWithoutRequiredFlags(t *testing.T) {
	version = "v1.2.3"
	t.Cleanup(func() { version = "" })

	out, _, err := execute([]string{"--version"}, "")
	require.NoError(t, err)
	assert.Contains(t, out, "v1.2.3")
}

func TestCommandArgumentErrorsShowUsage(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"missing target", []string{"--framing", "lp2be"}, `required flag(s) "target" not set`},
		{"missing framing", []string{"--target", "tcp:h:1"}, `required flag(s) "framing" not set`},
		{"bad target", []string{"--target", "foo:bar", "--framing", "lp2be"}, `unknown transport "foo"`},
		{"bad framing", []string{"--target", "tcp:h:1", "--framing", "lp9"}, `unknown framing "lp9"`},
		{"ambiguous byte order", []string{"--target", "tcp:h:1", "--framing", "lp2"}, "use lp2be (big endian) or lp2le (little endian)"},
		{"flag of another transport", []string{"--target", "tcp:h:1", "--framing", "lp2be", "--baud", "115200"}, "--baud only applies to the serial transports"},
		{"cert without key", []string{"--target", "tls:h:1", "--framing", "lp2be", "--tls-cert", "c.pem"}, "tls-key"},
		{"bad parity", []string{"--target", "serial:/dev/x", "--framing", "lp2be", "--parity", "x"}, `invalid --parity "x"`},
		{"positional args", []string{"--target", "tcp:h:1", "--framing", "lp2be", "extra"}, "unknown command"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out, errOut, err := execute(tt.args, "")
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.want)
			assert.Contains(t, out+errOut, "Usage:")
		})
	}
}

func TestCommandOverTCP(t *testing.T) {
	protocol := ondari.NewProtocol(framing.Enclosed([]byte(","), []byte(";")), mux.Sequential())
	ctx, cancel := context.WithCancel(context.Background())
	listener, err := tcp.Listen(ctx, "127.0.0.1:0")
	require.NoError(t, err)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = ondari.Serve(ctx, listener, ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
			return bytes.ToUpper(request), nil
		}), protocol)
	}()
	t.Cleanup(func() {
		cancel()
		listener.Close()
		<-done
	})

	out, _, err := execute([]string{"--target", "tcp:" + listener.Addr().String(), "--framing", `enclosed:\,,;`}, "hello\n")
	require.NoError(t, err)
	assert.Equal(t, "> < HELLO\n> \n", out)
}
