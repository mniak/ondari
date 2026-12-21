package tcp_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/transport/tcp"
)

func ExampleDial() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ln, err := tcp.Listen(ctx, "127.0.0.1:0")
	if err != nil {
		fmt.Println(err)
		return
	}
	go ondari.Serve(ctx, ln, upperCaseHandler, protocol)

	client, err := tcp.Dial(ctx, ln.Addr().String(), protocol)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer client.Close()
	response, err := client.Send(ctx, []byte("ping"))
	fmt.Println(string(response), err)
	// Output: PING <nil>
}

func ExampleDial_reconnect() {
	client, err := tcp.Dial(context.Background(), "server.example:1500",
		ondari.ClientOptions(protocol, ondari.WithReconnect(ondari.ExponentialBackoff(100*time.Millisecond, 10*time.Second))),
		tcp.WithTimeout(5*time.Second),
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer client.Close()
}

func ExampleDialTLS() {
	client, err := tcp.DialTLS(context.Background(), "server.example:1500", protocol,
		tcp.TrustFiles("ca.pem"),
		tcp.ClientCertificateFiles("client.pem", "client.key"),
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer client.Close()
}

func ExampleServe() {
	err := tcp.Serve(context.Background(), ":1500", upperCaseHandler, protocol)
	fmt.Println(err)
}

func ExampleServeTLS() {
	err := tcp.ServeTLS(context.Background(), ":1500", upperCaseHandler, protocol,
		tcp.CertificateFiles("server.pem", "server.key"),
	)
	fmt.Println(err)
}

func ExampleListen() {
	ctx := context.Background()
	ln, err := tcp.Listen(ctx, "127.0.0.1:0")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer ln.Close()

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		io.Copy(conn, conn)
	}()

	conn, err := tcp.NewDialer(ln.Addr().String()).Dial(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer conn.Close()
	conn.Write([]byte("ping"))
	buf := make([]byte, 4)
	io.ReadFull(conn, buf)
	fmt.Printf("%s\n", buf)
	// Output: ping
}

func ExampleWithTLS() {
	client, err := tcp.Dial(context.Background(), "server.example:1500", protocol,
		tcp.WithTimeout(5*time.Second),
		tcp.WithTLS(
			tcp.TrustFiles("ca.pem"),
			tcp.ServerName("backend.internal"),
			tcp.ClientCertificateFiles("client.pem", "client.key"),
			tcp.MinVersion(tls.VersionTLS13),
		),
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer client.Close()
}

func ExampleDialer() {
	dialer := tcp.NewDialer("server.example:1500", tcp.WithTLS())
	conn, err := dialer.Dial(context.Background())
	if err != nil {
		fmt.Println(err)
		return
	}
	defer conn.Close()
}

func ExampleWithServerTLS() {
	ln, err := tcp.Listen(context.Background(), ":1500",
		tcp.WithServerTLS(
			tcp.CertificateFiles("server.pem", "server.key"),
			tcp.ClientCAsFiles("clients-ca.pem"),
			tcp.RequireClientCert(),
		),
		tcp.WithHandshakeTimeout(5*time.Second),
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer ln.Close()
}

func ExampleWithServerTLS_noCertificate() {
	_, err := tcp.Listen(context.Background(), "127.0.0.1:0", tcp.WithServerTLS())
	fmt.Println(err)
	// Output: tcp: server TLS needs a certificate
}

func ExampleTrustPEM_invalid() {
	_, err := tcp.DialTLS(context.Background(), "127.0.0.1:1", protocol, tcp.TrustPEM(nil))
	fmt.Println(err)
	// Output: tcp: no valid certificate found in trusted PEM #0
}

func ExampleInspectServerCertificate() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	client, err := tcp.DialTLS(context.Background(), "server.example:1500", protocol,
		tcp.InspectServerCertificate(func(check tcp.CertificateCheck) {
			if check.Err != nil {
				logger.Error("server certificate rejected", "check", check)
			}
		}),
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer client.Close()
}
