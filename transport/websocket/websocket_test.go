package websocket_test

import (
	"context"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
	"github.com/mniak/ondari/transport/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var protocol = ondari.Options(
	ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)),
	ondari.WithMux(mux.TagPrefix(4)),
)

func upperCaseHandler(_ context.Context, request []byte) ([]byte, error) {
	return []byte(strings.ToUpper(string(request))), nil
}

func TestHandlerAndDial(t *testing.T) {
	srv := httptest.NewServer(websocket.Handler(ondari.HandlerFunc(upperCaseHandler), protocol))
	defer srv.Close()

	ctx := context.Background()
	client, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), protocol)
	require.NoError(t, err)
	defer client.Close()

	for _, word := range []string{"ping", "pong", strings.Repeat("x", 50000)} {
		response, err := client.Send(ctx, []byte(word))
		require.NoError(t, err)
		assert.Equal(t, strings.ToUpper(word), string(response))
	}
}

func TestServeStopsWithTheContext(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- websocket.ServeListener(ctx, ln, ondari.HandlerFunc(upperCaseHandler), protocol) }()

	client, err := websocket.Dial(ctx, "ws://"+ln.Addr().String()+"/", protocol)
	require.NoError(t, err)
	defer client.Close()
	response, err := client.Send(ctx, []byte("ping"))
	require.NoError(t, err)
	assert.Equal(t, "PING", string(response))

	cancel()
	select {
	case err := <-done:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not stop")
	}
}
