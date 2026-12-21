package tcp_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/mniak/ondari/tcp"
)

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

	conn, err := tcp.Dial(ctx, ln.Addr().String())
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

func ExampleDial_tls() {
	conn, err := tcp.Dial(context.Background(), "server.example:1500",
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
	defer conn.Close()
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
	_, err := tcp.Dial(context.Background(), "127.0.0.1:1",
		tcp.WithTLS(tcp.TrustPEM(nil)),
	)
	fmt.Println(err)
	// Output: tcp: no valid certificate found in trusted PEM #0
}

func ExampleInspectServerCertificate() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	conn, err := tcp.Dial(context.Background(), "server.example:1500",
		tcp.WithTLS(tcp.InspectServerCertificate(func(check tcp.CertificateCheck) {
			if check.Err != nil {
				logger.Error("server certificate rejected", "check", check)
			}
		})),
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer conn.Close()
}
