package tcp_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/internal/testpki"
	"github.com/mniak/ondari/mux"
	"github.com/mniak/ondari/transport/tcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var protocol = ondari.NewProtocol(framing.LengthPrefix(framing.Uint16BE), mux.TagPrefix(4))

var upperCaseHandler = ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
	return bytes.ToUpper(request), nil
})

func startServer(t *testing.T, opts ...tcp.ListenOption) string {
	t.Helper()
	ln, err := tcp.Listen(context.Background(), "127.0.0.1:0", opts...)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = ondari.Serve(ctx, ln, upperCaseHandler, protocol)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return ln.Addr().String()
}

func connect(t *testing.T, address string, opts ...tcp.Option) (*ondari.Client, error) {
	t.Helper()
	conn, err := dialConn(context.Background(), address, opts...)
	if err != nil {
		return nil, err
	}
	c, err := ondari.NewClient(conn, protocol, ondari.WithRequestTimeout(2*time.Second))
	require.NoError(t, err)
	t.Cleanup(func() { c.Close() })
	return c, nil
}

func roundTrip(t *testing.T, address string, opts ...tcp.Option) error {
	t.Helper()
	c, err := connect(t, address, opts...)
	if err != nil {
		return err
	}
	got, err := c.Send(context.Background(), []byte("hello"))
	if err != nil {
		return err
	}
	assert.Equal(t, "HELLO", string(got))
	return nil
}

func serverPair(t *testing.T, pki *testpki.PKI) testpki.Pair {
	t.Helper()
	return pki.ServerCert(t)
}

func TestPlainTCP(t *testing.T) {
	address := startServer(t)

	c, err := connect(t, address)
	require.NoError(t, err)

	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := c.Send(context.Background(), []byte("abc"))
			assert.NoError(t, err)
			assert.Equal(t, "ABC", string(got))
		}()
	}
	wg.Wait()
}

func TestTLSTrust(t *testing.T) {
	pki := testpki.New(t)
	server := serverPair(t, pki)
	address := startServer(t, tcp.WithServerTLS(tcp.CertificatePEM(server.CertPEM, server.KeyPEM)))

	t.Run("chain as PEM", func(t *testing.T) {
		assert.NoError(t, roundTrip(t, address, tcp.WithTLS(tcp.TrustPEM(pki.CAPEM))))
	})
	t.Run("chain as files", func(t *testing.T) {
		assert.NoError(t, roundTrip(t, address, tcp.WithTLS(tcp.TrustFiles(pki.WriteCA(t)))))
	})
	t.Run("chain as a pool", func(t *testing.T) {
		assert.NoError(t, roundTrip(t, address, tcp.WithTLS(tcp.TrustPool(pki.Pool()))))
	})
	t.Run("several sources add up", func(t *testing.T) {
		other := testpki.New(t)
		assert.NoError(t, roundTrip(t, address, tcp.WithTLS(tcp.TrustPEM(other.CAPEM), tcp.TrustFiles(pki.WriteCA(t)))))
	})
	t.Run("server signed by another authority is rejected", func(t *testing.T) {
		other := testpki.New(t)
		err := roundTrip(t, address, tcp.WithTLS(tcp.TrustPEM(other.CAPEM)))
		var verify *tls.CertificateVerificationError
		assert.ErrorAs(t, err, &verify)
	})
	t.Run("system roots do not know the test authority", func(t *testing.T) {
		err := roundTrip(t, address, tcp.WithTLS())
		var verify *tls.CertificateVerificationError
		assert.ErrorAs(t, err, &verify)
	})
	t.Run("skip verify accepts any server", func(t *testing.T) {
		assert.NoError(t, roundTrip(t, address, tcp.WithTLS(tcp.SkipVerify())))
	})
	t.Run("plain client against a TLS server fails", func(t *testing.T) {
		assert.Error(t, roundTrip(t, address))
	})
}

func TestTLSIntermediateChain(t *testing.T) {
	root := testpki.New(t)
	intermediate := root.Intermediate(t)
	server := intermediate.ServerCert(t)
	address := startServer(t, tcp.WithServerTLS(tcp.CertificatePEM(server.CertPEM, server.KeyPEM)))

	t.Run("trusting the root", func(t *testing.T) {
		assert.NoError(t, roundTrip(t, address, tcp.WithTLS(tcp.TrustPEM(root.CAPEM))))
	})
	t.Run("trusting the intermediate", func(t *testing.T) {
		assert.NoError(t, roundTrip(t, address, tcp.WithTLS(tcp.TrustPEM(intermediate.CAPEM))))
	})
	t.Run("trusting another root", func(t *testing.T) {
		assert.Error(t, roundTrip(t, address, tcp.WithTLS(tcp.TrustPEM(testpki.New(t).CAPEM))))
	})
}

func TestTLSServerName(t *testing.T) {
	pki := testpki.New(t)
	server := pki.ServerCertForNamesOnly(t, "backend.internal")
	address := startServer(t, tcp.WithServerTLS(tcp.CertificatePEM(server.CertPEM, server.KeyPEM)))

	t.Run("address does not match the certificate", func(t *testing.T) {
		err := roundTrip(t, address, tcp.WithTLS(tcp.TrustPEM(pki.CAPEM)))
		var verify *tls.CertificateVerificationError
		assert.ErrorAs(t, err, &verify)
	})
	t.Run("server name matching the certificate", func(t *testing.T) {
		assert.NoError(t, roundTrip(t, address, tcp.WithTLS(tcp.TrustPEM(pki.CAPEM), tcp.ServerName("backend.internal"))))
	})
	t.Run("server name not matching the certificate", func(t *testing.T) {
		err := roundTrip(t, address, tcp.WithTLS(tcp.TrustPEM(pki.CAPEM), tcp.ServerName("other.internal")))
		var verify *tls.CertificateVerificationError
		assert.ErrorAs(t, err, &verify)
	})
}

func TestTLSServerNameIsSentToTheServer(t *testing.T) {
	pki := testpki.New(t)
	server := pki.ServerCertForNamesOnly(t, "backend.internal")
	cert := server.TLS(t)
	seen := make(chan string, 1)

	raw, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer raw.Close()
	go func() {
		conn, err := raw.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = tls.Server(conn, &tls.Config{GetCertificate: func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
			seen <- hello.ServerName
			return &cert, nil
		}}).Handshake()
	}()

	conn, err := dialConn(context.Background(), raw.Addr().String(), tcp.WithTLS(tcp.TrustPEM(pki.CAPEM), tcp.ServerName("backend.internal")))
	require.NoError(t, err)
	defer conn.Close()

	assert.Equal(t, "backend.internal", <-seen)
}

func TestMutualTLS(t *testing.T) {
	pki := testpki.New(t)
	server := serverPair(t, pki)
	client := pki.ClientCert(t)
	certFile, keyFile := client.WriteFiles(t)
	address := startServer(t, tcp.WithServerTLS(
		tcp.CertificatePEM(server.CertPEM, server.KeyPEM),
		tcp.ClientCAsPEM(pki.CAPEM),
		tcp.RequireClientCert(),
	))
	trust := tcp.TrustPEM(pki.CAPEM)

	t.Run("credentials as PEM", func(t *testing.T) {
		assert.NoError(t, roundTrip(t, address, tcp.WithTLS(trust, tcp.ClientCertificatePEM(client.CertPEM, client.KeyPEM))))
	})
	t.Run("credentials as files", func(t *testing.T) {
		assert.NoError(t, roundTrip(t, address, tcp.WithTLS(trust, tcp.ClientCertificateFiles(certFile, keyFile))))
	})
	t.Run("credentials as a certificate", func(t *testing.T) {
		assert.NoError(t, roundTrip(t, address, tcp.WithTLS(trust, tcp.ClientCertificate(client.TLS(t)))))
	})
	t.Run("credentials with skip verify", func(t *testing.T) {
		assert.NoError(t, roundTrip(t, address, tcp.WithTLS(tcp.SkipVerify(), tcp.ClientCertificate(client.TLS(t)))))
	})
	t.Run("no credentials", func(t *testing.T) {
		assert.Error(t, roundTrip(t, address, tcp.WithTLS(trust)))
	})
	t.Run("credentials from another authority", func(t *testing.T) {
		stranger := testpki.New(t).ClientCert(t)
		assert.Error(t, roundTrip(t, address, tcp.WithTLS(trust, tcp.ClientCertificatePEM(stranger.CertPEM, stranger.KeyPEM))))
	})
}

func TestOptionalClientCertificates(t *testing.T) {
	pki := testpki.New(t)
	server := serverPair(t, pki)
	client := pki.ClientCert(t)
	address := startServer(t, tcp.WithServerTLS(
		tcp.CertificatePEM(server.CertPEM, server.KeyPEM),
		tcp.ClientCAsFiles(pki.WriteCA(t)),
	))
	trust := tcp.TrustPEM(pki.CAPEM)

	assert.NoError(t, roundTrip(t, address, tcp.WithTLS(trust)))
	assert.NoError(t, roundTrip(t, address, tcp.WithTLS(trust, tcp.ClientCertificatePEM(client.CertPEM, client.KeyPEM))))
	stranger := testpki.New(t).ClientCert(t)
	assert.Error(t, roundTrip(t, address, tcp.WithTLS(trust, tcp.ClientCertificatePEM(stranger.CertPEM, stranger.KeyPEM))))
}

func TestTLSVersions(t *testing.T) {
	pki := testpki.New(t)
	server := serverPair(t, pki)
	address := startServer(t, tcp.WithServerTLS(tcp.CertificatePEM(server.CertPEM, server.KeyPEM), tcp.ServerMinVersion(tls.VersionTLS13)))

	conn, err := dialConn(context.Background(), address, tcp.WithTLS(tcp.TrustPEM(pki.CAPEM)))
	require.NoError(t, err)
	defer conn.Close()
	assert.Equal(t, uint16(tls.VersionTLS13), conn.(*tls.Conn).ConnectionState().Version)

	conn, err = dialConn(context.Background(), address, tcp.WithTLS(tcp.TrustPEM(pki.CAPEM), tcp.MinVersion(tls.VersionTLS13)))
	require.NoError(t, err)
	conn.Close()
}

func TestClientTLSOptionErrors(t *testing.T) {
	pki := testpki.New(t)
	client := pki.ClientCert(t)
	address := startServer(t)

	tests := map[string]struct {
		opts []tcp.ClientTLSOption
		want error
	}{
		"invalid trusted PEM":       {[]tcp.ClientTLSOption{tcp.TrustPEM([]byte("garbage"))}, tcp.ErrNoValidCertificates},
		"missing trusted file":      {[]tcp.ClientTLSOption{tcp.TrustFiles("/does/not/exist.pem")}, nil},
		"nil pool":                  {[]tcp.ClientTLSOption{tcp.TrustPool(nil)}, nil},
		"pool after other sources":  {[]tcp.ClientTLSOption{tcp.TrustPEM(pki.CAPEM), tcp.TrustPool(x509.NewCertPool())}, nil},
		"two client certificates":   {[]tcp.ClientTLSOption{tcp.ClientCertificate(client.TLS(t)), tcp.ClientCertificate(client.TLS(t))}, tcp.ErrMultipleClientCertificates},
		"mismatched key":            {[]tcp.ClientTLSOption{tcp.ClientCertificatePEM(client.CertPEM, pki.ClientCert(t).KeyPEM)}, nil},
		"missing certificate files": {[]tcp.ClientTLSOption{tcp.ClientCertificateFiles("/no/cert.pem", "/no/key.pem")}, nil},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := dialConn(context.Background(), address, tcp.WithTLS(tt.opts...))
			require.Error(t, err)
			assert.ErrorIs(t, err, tcp.ErrInvalidTLSConfig)
			if tt.want != nil {
				assert.ErrorIs(t, err, tt.want)
			}
		})
	}
}

func TestServerTLSOptionErrors(t *testing.T) {
	pki := testpki.New(t)
	server := serverPair(t, pki)
	cert := tcp.CertificatePEM(server.CertPEM, server.KeyPEM)

	tests := map[string]struct {
		opts []tcp.ServerTLSOption
		want error
	}{
		"no certificate":                  {nil, tcp.ErrNoServerCertificate},
		"require client cert without CAs": {[]tcp.ServerTLSOption{cert, tcp.RequireClientCert()}, tcp.ErrNoClientCAs},
		"invalid client CA PEM":           {[]tcp.ServerTLSOption{cert, tcp.ClientCAsPEM([]byte("garbage"))}, tcp.ErrNoValidCertificates},
		"missing client CA file":          {[]tcp.ServerTLSOption{cert, tcp.ClientCAsFiles("/does/not/exist.pem")}, nil},
		"missing certificate files":       {[]tcp.ServerTLSOption{tcp.CertificateFiles("/no/cert.pem", "/no/key.pem")}, nil},
		"mismatched key":                  {[]tcp.ServerTLSOption{tcp.CertificatePEM(server.CertPEM, pki.ServerCert(t).KeyPEM)}, nil},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := tcp.Listen(context.Background(), "127.0.0.1:0", tcp.WithServerTLS(tt.opts...))
			require.Error(t, err)
			assert.ErrorIs(t, err, tcp.ErrInvalidTLSConfig)
			if tt.want != nil {
				assert.ErrorIs(t, err, tt.want)
			}
		})
	}
}

func TestServerCertificateFiles(t *testing.T) {
	pki := testpki.New(t)
	certFile, keyFile := pki.ServerCert(t).WriteFiles(t)
	address := startServer(t, tcp.WithServerTLS(tcp.CertificateFiles(certFile, keyFile)))

	assert.NoError(t, roundTrip(t, address, tcp.WithTLS(tcp.TrustPEM(pki.CAPEM))))
}

func silentServer(t *testing.T) string {
	t.Helper()
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var mu sync.Mutex
	var held []net.Conn
	t.Cleanup(func() {
		raw.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range held {
			c.Close()
		}
	})
	go func() {
		for {
			c, err := raw.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			held = append(held, c)
			mu.Unlock()
		}
	}()
	return raw.Addr().String()
}

func TestDialTimeoutCoversTheHandshake(t *testing.T) {
	address := silentServer(t)

	start := time.Now()
	_, err := dialConn(context.Background(), address, tcp.WithTLS(tcp.SkipVerify()), tcp.WithTimeout(100*time.Millisecond))

	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, time.Since(start), 3*time.Second)
}

func TestDialHasADefaultTimeout(t *testing.T) {
	assert.Equal(t, 10*time.Second, tcp.DefaultTimeout)
}

func TestDialWithoutTimeoutFollowsTheContext(t *testing.T) {
	address := silentServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	_, err := dialConn(ctx, address, tcp.WithTLS(tcp.SkipVerify()), tcp.WithTimeout(0))

	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestDialRefused(t *testing.T) {
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := raw.Addr().String()
	raw.Close()

	_, err = dialConn(context.Background(), address)

	assert.Error(t, err)
}

func TestServerHandshakeTimeout(t *testing.T) {
	pki := testpki.New(t)
	server := serverPair(t, pki)
	ln, err := tcp.Listen(context.Background(), "127.0.0.1:0",
		tcp.WithServerTLS(tcp.CertificatePEM(server.CertPEM, server.KeyPEM)),
		tcp.WithHandshakeTimeout(100*time.Millisecond),
	)
	require.NoError(t, err)
	defer ln.Close()

	silent, err := net.Dial("tcp", ln.Addr().String())
	require.NoError(t, err)
	defer silent.Close()

	channel, err := ln.Accept()
	require.NoError(t, err)
	defer channel.Close()

	start := time.Now()
	_, err = channel.Read(make([]byte, 1))

	assert.Error(t, err)
	assert.Less(t, time.Since(start), 3*time.Second)
}

func TestSlowHandshakeDoesNotBlockOtherClients(t *testing.T) {
	pki := testpki.New(t)
	server := serverPair(t, pki)
	address := startServer(t, tcp.WithServerTLS(tcp.CertificatePEM(server.CertPEM, server.KeyPEM)))

	silent, err := net.Dial("tcp", address)
	require.NoError(t, err)
	defer silent.Close()

	assert.NoError(t, roundTrip(t, address, tcp.WithTLS(tcp.TrustPEM(pki.CAPEM))))
}

func TestHandshakeTimeoutDoesNotLimitTheConversation(t *testing.T) {
	pki := testpki.New(t)
	server := serverPair(t, pki)
	address := startServer(t,
		tcp.WithServerTLS(tcp.CertificatePEM(server.CertPEM, server.KeyPEM)),
		tcp.WithHandshakeTimeout(100*time.Millisecond),
	)
	c, err := connect(t, address, tcp.WithTLS(tcp.TrustPEM(pki.CAPEM)))
	require.NoError(t, err)

	_, err = c.Send(context.Background(), []byte("first"))
	require.NoError(t, err)
	time.Sleep(250 * time.Millisecond)
	got, err := c.Send(context.Background(), []byte("later"))

	require.NoError(t, err)
	assert.Equal(t, "LATER", string(got))
}

func TestRequestTimeoutOverTCPUsesDeadlines(t *testing.T) {
	ln, err := tcp.Listen(context.Background(), "127.0.0.1:0")
	require.NoError(t, err)
	release := make(chan struct{})
	defer close(release)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = ondari.Serve(ctx, ln, ondari.HandlerFunc(func(ctx context.Context, r []byte) ([]byte, error) {
			select {
			case <-release:
			case <-ctx.Done():
			}
			return r, nil
		}), ondari.NewProtocol(framing.LengthPrefix(framing.Uint16BE), mux.Sequential()))
	}()
	defer func() {
		cancel()
		<-done
	}()

	conn, err := dialConn(context.Background(), ln.Addr().String())
	require.NoError(t, err)
	c, err := ondari.NewClient(conn, ondari.NewProtocol(framing.LengthPrefix(framing.Uint16BE), mux.Sequential()), ondari.WithRequestTimeout(100*time.Millisecond))
	require.NoError(t, err)
	defer c.Close()

	start := time.Now()
	_, err = c.Send(context.Background(), []byte("slow"))

	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, time.Since(start), 3*time.Second)
}

func TestListenerLifecycle(t *testing.T) {
	ln, err := tcp.Listen(context.Background(), "127.0.0.1:0")
	require.NoError(t, err)
	assert.NotEmpty(t, ln.Addr().String())

	require.NoError(t, ln.Close())
	_, err = ln.Accept()
	assert.True(t, errors.Is(err, net.ErrClosed))

	_, err = tcp.Listen(context.Background(), "256.0.0.1:0")
	assert.Error(t, err)
}

var _ ondari.Acceptor = (*tcp.Listener)(nil)
var _ ondari.Opener = (*tcp.Dialer)(nil)
var _ io.ReadWriteCloser = (net.Conn)(nil)

func TestReconnectAfterTheServerRestarts(t *testing.T) {
	ln, err := tcp.Listen(context.Background(), "127.0.0.1:0")
	require.NoError(t, err)
	address := ln.Addr().String()
	run := func(ln *tcp.Listener) func() {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = ondari.Serve(ctx, ln, upperCaseHandler, protocol)
		}()
		return func() {
			cancel()
			<-done
		}
	}
	stop := run(ln)

	c, err := ondari.Connect(context.Background(), tcp.NewDialer(address, tcp.WithTimeout(time.Second)), protocol, ondari.WithReconnect(nil))
	require.NoError(t, err)
	defer c.Close()
	got, err := c.Send(context.Background(), []byte("before"))
	require.NoError(t, err)
	assert.Equal(t, "BEFORE", string(got))

	stop()
	_, err = c.Send(context.Background(), []byte("down"))
	assert.Error(t, err)

	ln, err = tcp.Listen(context.Background(), address)
	require.NoError(t, err)
	defer run(ln)()

	assert.Eventually(t, func() bool {
		got, err := c.Send(context.Background(), []byte("after"))
		return err == nil && string(got) == "AFTER"
	}, 5*time.Second, 20*time.Millisecond)
}

func TestDialerFailure(t *testing.T) {
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := raw.Addr().String()
	raw.Close()

	conn, err := tcp.NewDialer(address).Dial(context.Background())

	assert.Error(t, err)
	assert.Nil(t, conn)
}

func dialConn(ctx context.Context, address string, opts ...tcp.Option) (net.Conn, error) {
	conn, err := tcp.NewDialer(address, opts...).Dial(ctx)
	if err != nil {
		return nil, err
	}
	return conn.(net.Conn), nil
}

func TestNetworkErrorsAreNotConfigErrors(t *testing.T) {
	pki := testpki.New(t)
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := raw.Addr().String()
	require.NoError(t, raw.Close())

	_, err = dialConn(context.Background(), address, tcp.WithTLS(tcp.TrustPEM(pki.CAPEM)))

	require.Error(t, err)
	assert.NotErrorIs(t, err, tcp.ErrInvalidTLSConfig)
}
