package unix_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
	"github.com/mniak/ondari/transport/unix"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var protocol = ondari.NewProtocol(framing.LengthPrefix(framing.Uint16BE), mux.Sequential())

func upperCaseHandler(_ context.Context, request []byte) ([]byte, error) {
	return []byte(strings.ToUpper(string(request))), nil
}

func socketPath(t *testing.T) string {
	dir, err := os.MkdirTemp("", "ondari")
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(dir) })
	return filepath.Join(dir, "s.sock")
}

func TestServeAndDial(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	path := socketPath(t)
	ln, err := unix.Listen(ctx, path)
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- ondari.Serve(ctx, ln, ondari.HandlerFunc(upperCaseHandler), protocol) }()

	client, err := unix.Dial(ctx, path, protocol)
	require.NoError(t, err)
	response, err := client.Send(ctx, []byte("ping"))
	require.NoError(t, err)
	assert.Equal(t, "PING", string(response))
	require.NoError(t, client.Close())

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not stop")
	}
	_, err = os.Stat(path)
	assert.True(t, os.IsNotExist(err), "socket file should be removed")
}

func TestDialFailsWithoutServer(t *testing.T) {
	_, err := unix.Dial(context.Background(), socketPath(t), protocol, unix.WithTimeout(time.Second))
	assert.Error(t, err)
}
