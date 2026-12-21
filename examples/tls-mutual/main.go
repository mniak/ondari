// Command tls-mutual serves a protocol over TLS and calls it with a client
// certificate (mutual TLS). The certificates are generated in memory.
//
//	go run ./examples/tls-mutual
package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"log"
	"math/big"
	"net"
	"time"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
	"github.com/mniak/ondari/transport/tcp"
)

var protocol = ondari.NewProtocol(framing.LengthPrefix(framing.Uint16BE), mux.Sequential())

var upperCaseHandler = ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
	return bytes.ToUpper(request), nil
})

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ca, err := newCA()
	if err != nil {
		return err
	}
	serverCert, serverKey, err := ca.issue("localhost", x509.ExtKeyUsageServerAuth)
	if err != nil {
		return err
	}
	clientCert, clientKey, err := ca.issue("example-client", x509.ExtKeyUsageClientAuth)
	if err != nil {
		return err
	}

	ln, err := tcp.Listen(ctx, "127.0.0.1:0", tcp.WithServerTLS(
		tcp.CertificatePEM(serverCert, serverKey),
		tcp.ClientCAsPEM(ca.certPEM),
		tcp.RequireClientCert(),
	))
	if err != nil {
		return err
	}
	go ondari.Serve(ctx, ln, upperCaseHandler, protocol)

	client, err := tcp.DialTLS(ctx, ln.Addr().String(), protocol,
		tcp.TrustPEM(ca.certPEM),
		tcp.ServerName("localhost"),
		tcp.ClientCertificatePEM(clientCert, clientKey),
		tcp.InspectServerCertificate(func(check tcp.CertificateCheck) {
			fmt.Printf("server certificate checked against %q, error: %v\n", check.ServerName, check.Err)
		}),
	)
	if err != nil {
		return err
	}
	defer client.Close()

	response, err := client.Send(ctx, []byte("secret"))
	if err != nil {
		return err
	}
	fmt.Printf("secret -> %s\n", response)

	anonymous, err := tcp.DialTLS(ctx, ln.Addr().String(), protocol, tcp.TrustPEM(ca.certPEM), tcp.ServerName("localhost"))
	if err == nil {
		defer anonymous.Close()
		_, err = anonymous.Send(ctx, []byte("secret"))
	}
	fmt.Printf("without a client certificate: %v\n", err)
	return nil
}

type authority struct {
	cert    *x509.Certificate
	key     *ecdsa.PrivateKey
	certPEM []byte
}

func newCA() (*authority, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "example CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	return &authority{cert: cert, key: key, certPEM: pemBlock("CERTIFICATE", der)}, nil
}

func (a *authority) issue(name string, usage x509.ExtKeyUsage) (certPEM, keyPEM []byte, err error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	serial, err := rand.Int(rand.Reader, big.NewInt(1<<62))
	if err != nil {
		return nil, nil, err
	}
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: name},
		DNSNames:     []string{name},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{usage},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, a.cert, &key.PublicKey, a.key)
	if err != nil {
		return nil, nil, err
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, nil, err
	}
	return pemBlock("CERTIFICATE", der), pemBlock("EC PRIVATE KEY", keyDER), nil
}

func pemBlock(kind string, der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der})
}
