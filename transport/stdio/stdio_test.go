package stdio_test

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
	"github.com/mniak/ondari/transport/stdio"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var protocol = ondari.NewProtocol(framing.LengthPrefix(framing.Uint16BE), mux.Sequential())

func upperCaseHandler(_ context.Context, request []byte) ([]byte, error) {
	return []byte(strings.ToUpper(string(request))), nil
}

func TestMain(m *testing.M) {
	if os.Getenv("ONDARI_STDIO_CHILD") == "1" {
		_ = stdio.Serve(context.Background(), ondari.HandlerFunc(upperCaseHandler), protocol)
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func child() *stdio.Command {
	cmd := stdio.NewCommand(os.Args[0])
	cmd.Env = append(os.Environ(), "ONDARI_STDIO_CHILD=1")
	return cmd
}

func TestDialSubprocess(t *testing.T) {
	ctx := context.Background()
	client, err := stdio.Dial(ctx, child(), protocol)
	require.NoError(t, err)
	for _, word := range []string{"ping", "pong"} {
		response, err := client.Send(ctx, []byte(word))
		require.NoError(t, err)
		assert.Equal(t, strings.ToUpper(word), string(response))
	}
	assert.NoError(t, client.Close())
}

func TestDialMissingProgram(t *testing.T) {
	_, err := stdio.Dial(context.Background(), stdio.NewCommand("/nonexistent/ondari-program"), protocol)
	assert.Error(t, err)
}

func TestCloseIsIdempotent(t *testing.T) {
	ch, err := child().Open(context.Background())
	require.NoError(t, err)
	first := ch.Close()
	assert.Equal(t, first, ch.Close())
}
