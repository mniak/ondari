package tcp_test

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/internal/testpki"
	"github.com/mniak/ondari/transport/tcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func freeAddress(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := ln.Addr().String()
	require.NoError(t, ln.Close())
	return address
}

func serveInBackground(t *testing.T, serve func(ctx context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			assert.ErrorIs(t, err, context.Canceled)
		case <-time.After(5 * time.Second):
			t.Error("Serve did not stop")
		}
	})
}

func dialEventually(t *testing.T, dial func() (*ondari.Client, error)) *ondari.Client {
	t.Helper()
	var c *ondari.Client
	require.Eventually(t, func() bool {
		var err error
		c, err = dial()
		return err == nil
	}, 5*time.Second, 10*time.Millisecond)
	t.Cleanup(func() { c.Close() })
	return c
}

func TestServeAndDial(t *testing.T) {
	address := freeAddress(t)
	serveInBackground(t, func(ctx context.Context) error {
		return tcp.Serve(ctx, address, upperCaseHandler, protocol)
	})

	c := dialEventually(t, func() (*ondari.Client, error) {
		return tcp.Dial(context.Background(), address, protocol, tcp.WithTimeout(time.Second))
	})
	got, err := c.Send(context.Background(), []byte("abc"))

	require.NoError(t, err)
	assert.Equal(t, "ABC", string(got))
}

func TestServeTLSAndDialTLS(t *testing.T) {
	pki := testpki.New(t)
	server := pki.ServerCert(t)
	address := freeAddress(t)
	serveInBackground(t, func(ctx context.Context) error {
		return tcp.ServeTLS(ctx, address, upperCaseHandler, protocol, tcp.CertificatePEM(server.CertPEM, server.KeyPEM))
	})

	c := dialEventually(t, func() (*ondari.Client, error) {
		return tcp.DialTLS(context.Background(), address, protocol, tcp.TrustPEM(pki.CAPEM))
	})
	got, err := c.Send(context.Background(), []byte("abc"))

	require.NoError(t, err)
	assert.Equal(t, "ABC", string(got))

	_, err = tcp.DialTLS(context.Background(), address, protocol, tcp.TrustPEM(testpki.New(t).CAPEM))
	assert.Error(t, err)
}

func TestDialWithReconnect(t *testing.T) {
	address := freeAddress(t)
	start := func() context.CancelFunc {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = tcp.Serve(ctx, address, upperCaseHandler, protocol)
		}()
		return func() {
			cancel()
			<-done
		}
	}
	stop := start()

	c := dialEventually(t, func() (*ondari.Client, error) {
		return tcp.Dial(context.Background(), address, ondari.ClientOptions(protocol, ondari.WithReconnect(nil)))
	})
	stop()
	_, err := c.Send(context.Background(), []byte("down"))
	assert.Error(t, err)

	defer start()()
	assert.Eventually(t, func() bool {
		got, err := c.Send(context.Background(), []byte("up"))
		return err == nil && string(got) == "UP"
	}, 5*time.Second, 20*time.Millisecond)
}

func TestShortcutsWithoutProtocol(t *testing.T) {
	address := freeAddress(t)
	serveInBackground(t, func(ctx context.Context) error {
		return tcp.Serve(ctx, address, upperCaseHandler, nil)
	})

	c := dialEventually(t, func() (*ondari.Client, error) {
		return tcp.Dial(context.Background(), address, nil)
	})
	got, err := c.Send(context.Background(), []byte("abc"))

	require.NoError(t, err)
	assert.Equal(t, "ABC", string(got))
}

func TestServeFailsWhenItCannotListen(t *testing.T) {
	err := tcp.Serve(context.Background(), "127.0.0.1:-1", upperCaseHandler, protocol)
	assert.Error(t, err)

	err = tcp.ServeTLS(context.Background(), "127.0.0.1:0", upperCaseHandler, protocol)
	assert.Error(t, err)
}

func TestDialFailsWhenItCannotConnect(t *testing.T) {
	_, err := tcp.Dial(context.Background(), freeAddress(t), protocol)
	assert.Error(t, err)
	var opErr *net.OpError
	assert.True(t, errors.As(err, &opErr))
}
