package tcp_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/mniak/ondari/internal/testpki"
	"github.com/mniak/ondari/transport/tcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type inspection struct {
	mu     sync.Mutex
	checks []tcp.CertificateCheck
}

func (i *inspection) record(c tcp.CertificateCheck) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.checks = append(i.checks, c)
}

func (i *inspection) only(t *testing.T) tcp.CertificateCheck {
	t.Helper()
	i.mu.Lock()
	defer i.mu.Unlock()
	require.Len(t, i.checks, 1)
	return i.checks[0]
}

func listenTLS(t *testing.T, pair testpki.Pair) string {
	t.Helper()
	return startServer(t, tcp.WithServerTLS(tcp.CertificatePEM(pair.CertPEM, pair.KeyPEM)))
}

func TestInspectionDoesNotChangeTheOutcome(t *testing.T) {
	root := testpki.New(t)
	intermediate := root.Intermediate(t)
	other := testpki.New(t)

	plain := listenTLS(t, root.ServerCert(t))
	chained := listenTLS(t, intermediate.ServerCert(t))
	namesOnly := listenTLS(t, root.ServerCertForNamesOnly(t, "backend.internal"))
	clientUsage := listenTLS(t, root.ClientCert(t))

	tests := []struct {
		name    string
		address string
		opts    []tcp.ClientTLSOption
		ok      bool
	}{
		{"trusted", plain, []tcp.ClientTLSOption{tcp.TrustPEM(root.CAPEM)}, true},
		{"other authority", plain, []tcp.ClientTLSOption{tcp.TrustPEM(other.CAPEM)}, false},
		{"system roots", plain, nil, false},
		{"chain trusting the root", chained, []tcp.ClientTLSOption{tcp.TrustPEM(root.CAPEM)}, true},
		{"chain trusting the intermediate", chained, []tcp.ClientTLSOption{tcp.TrustPEM(intermediate.CAPEM)}, true},
		{"address not in the certificate", namesOnly, []tcp.ClientTLSOption{tcp.TrustPEM(root.CAPEM)}, false},
		{"server name in the certificate", namesOnly, []tcp.ClientTLSOption{tcp.TrustPEM(root.CAPEM), tcp.ServerName("backend.internal")}, true},
		{"server name not in the certificate", namesOnly, []tcp.ClientTLSOption{tcp.TrustPEM(root.CAPEM), tcp.ServerName("other.internal")}, false},
		{"certificate meant for clients", clientUsage, []tcp.ClientTLSOption{tcp.TrustPEM(root.CAPEM)}, false},
		{"skip verify", clientUsage, []tcp.ClientTLSOption{tcp.SkipVerify()}, true},
		{"skip verify over a matching chain", plain, []tcp.ClientTLSOption{tcp.TrustPEM(root.CAPEM), tcp.SkipVerify()}, true},
		{"skip verify over another authority", plain, []tcp.ClientTLSOption{tcp.TrustPEM(other.CAPEM), tcp.SkipVerify()}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			standard := roundTrip(t, tt.address, tcp.WithTLS(tt.opts...))
			var seen inspection
			inspected := roundTrip(t, tt.address, tcp.WithTLS(append(tt.opts, tcp.InspectServerCertificate(seen.record))...))

			if tt.ok {
				assert.NoError(t, standard)
				assert.NoError(t, inspected)
			} else {
				var a, b *tls.CertificateVerificationError
				assert.ErrorAs(t, standard, &a)
				assert.ErrorAs(t, inspected, &b)
			}
			check := seen.only(t)
			if !check.Skipped {
				assert.Equal(t, tt.ok, check.Verified)
				assert.Equal(t, !tt.ok, check.Err != nil)
			}
		})
	}
}

func TestInspectionShowsWhyACertificateWasRejected(t *testing.T) {
	pki := testpki.New(t)

	t.Run("name mismatch", func(t *testing.T) {
		address := listenTLS(t, pki.ServerCertForNamesOnly(t, "backend.internal"))
		var seen inspection

		err := roundTrip(t, address, tcp.WithTLS(tcp.TrustPEM(pki.CAPEM), tcp.ServerName("proxy.internal"), tcp.InspectServerCertificate(seen.record)))

		require.Error(t, err)
		check := seen.only(t)
		assert.Equal(t, "proxy.internal", check.ServerName)
		require.NotEmpty(t, check.Certificates)
		assert.Equal(t, []string{"backend.internal"}, check.Certificates[0].DNSNames)
		assert.Contains(t, check.Err.Error(), "proxy.internal")
		assert.False(t, check.Verified)
	})

	t.Run("certificate meant for clients", func(t *testing.T) {
		address := listenTLS(t, pki.ClientCert(t))
		var seen inspection

		err := roundTrip(t, address, tcp.WithTLS(tcp.TrustPEM(pki.CAPEM), tcp.InspectServerCertificate(seen.record)))

		require.Error(t, err)
		check := seen.only(t)
		assert.Contains(t, check.Err.Error(), "usage")
	})

	t.Run("untrusted authority", func(t *testing.T) {
		address := listenTLS(t, pki.ServerCert(t))
		var seen inspection

		err := roundTrip(t, address, tcp.WithTLS(tcp.TrustPEM(testpki.New(t).CAPEM), tcp.InspectServerCertificate(seen.record)))

		require.Error(t, err)
		check := seen.only(t)
		assert.Equal(t, "CN=test-ca", check.Certificates[0].Issuer.String())
		assert.Contains(t, check.Err.Error(), "unknown authority")
	})
}

func TestInspectionOfAcceptedCertificates(t *testing.T) {
	root := testpki.New(t)
	intermediate := root.Intermediate(t)
	address := listenTLS(t, intermediate.ServerCert(t))

	t.Run("verified", func(t *testing.T) {
		var seen inspection
		require.NoError(t, roundTrip(t, address, tcp.WithTLS(tcp.TrustPEM(root.CAPEM), tcp.InspectServerCertificate(seen.record))))

		check := seen.only(t)
		assert.True(t, check.Verified)
		assert.False(t, check.Skipped)
		assert.NoError(t, check.Err)
		assert.Equal(t, "127.0.0.1", check.ServerName)
		require.Len(t, check.Certificates, 2)
		assert.Equal(t, "CN=test-server", check.Certificates[0].Subject.String())
		assert.Equal(t, "CN=test-intermediate", check.Certificates[1].Subject.String())
	})

	t.Run("skipped over a chain that would pass", func(t *testing.T) {
		var seen inspection
		require.NoError(t, roundTrip(t, address, tcp.WithTLS(tcp.TrustPEM(root.CAPEM), tcp.SkipVerify(), tcp.InspectServerCertificate(seen.record))))

		check := seen.only(t)
		assert.True(t, check.Skipped)
		assert.True(t, check.Verified)
		assert.NoError(t, check.Err)
		assert.Len(t, check.Certificates, 2)
	})

	t.Run("skipped over a chain that would fail", func(t *testing.T) {
		var seen inspection
		other := testpki.New(t)
		require.NoError(t, roundTrip(t, address, tcp.WithTLS(tcp.TrustPEM(other.CAPEM), tcp.SkipVerify(), tcp.InspectServerCertificate(seen.record))))

		check := seen.only(t)
		assert.True(t, check.Skipped)
		assert.False(t, check.Verified)
		var verr *tls.CertificateVerificationError
		assert.ErrorAs(t, check.Err, &verr)
	})

	t.Run("with client credentials", func(t *testing.T) {
		pki := testpki.New(t)
		server := pki.ServerCert(t)
		client := pki.ClientCert(t)
		mtls := startServer(t, tcp.WithServerTLS(
			tcp.CertificatePEM(server.CertPEM, server.KeyPEM),
			tcp.ClientCAsPEM(pki.CAPEM),
			tcp.RequireClientCert(),
		))
		var seen inspection

		require.NoError(t, roundTrip(t, mtls, tcp.WithTLS(
			tcp.TrustPEM(pki.CAPEM),
			tcp.ClientCertificatePEM(client.CertPEM, client.KeyPEM),
			tcp.InspectServerCertificate(seen.record),
		)))
		assert.True(t, seen.only(t).Verified)
	})
}

func TestInspectionLogsTheCertificate(t *testing.T) {
	pki := testpki.New(t)
	address := listenTLS(t, pki.ServerCertForNamesOnly(t, "backend.internal"))
	var out bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&out, nil))

	err := roundTrip(t, address, tcp.WithTLS(tcp.TrustPEM(pki.CAPEM), tcp.InspectServerCertificate(func(check tcp.CertificateCheck) {
		if check.Err != nil {
			logger.Error("server certificate rejected", "check", check)
		}
	})))
	require.Error(t, err)

	var entry struct {
		Check struct {
			ServerName  string `json:"server_name"`
			Verified    bool   `json:"verified"`
			Error       string `json:"error"`
			Certificate struct {
				Subject     string   `json:"subject"`
				Issuer      string   `json:"issuer"`
				DNSNames    []string `json:"dns_names"`
				ExtKeyUsage []string `json:"ext_key_usage"`
				SHA256      string   `json:"sha256"`
				NotAfter    string   `json:"not_after"`
			} `json:"certificate"`
		} `json:"check"`
	}
	require.NoError(t, json.Unmarshal(out.Bytes(), &entry), out.String())
	assert.Equal(t, "127.0.0.1", entry.Check.ServerName)
	assert.False(t, entry.Check.Verified)
	assert.NotEmpty(t, entry.Check.Error)
	assert.Equal(t, "CN=test-server", entry.Check.Certificate.Subject)
	assert.Equal(t, "CN=test-ca", entry.Check.Certificate.Issuer)
	assert.Equal(t, []string{"backend.internal"}, entry.Check.Certificate.DNSNames)
	assert.Equal(t, []string{"server_auth"}, entry.Check.Certificate.ExtKeyUsage)
	assert.Len(t, entry.Check.Certificate.SHA256, 64)
	assert.NotEmpty(t, entry.Check.Certificate.NotAfter)
	assert.False(t, strings.Contains(out.String(), "PRIVATE KEY"))
}

func TestInspectionLogsEveryCertificateOfTheChain(t *testing.T) {
	root := testpki.New(t)
	address := listenTLS(t, root.Intermediate(t).ServerCert(t))
	var out bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&out, nil))

	require.NoError(t, roundTrip(t, address, tcp.WithTLS(tcp.TrustPEM(root.CAPEM), tcp.InspectServerCertificate(func(check tcp.CertificateCheck) {
		logger.Info("server certificate", "check", check)
	}))))

	assert.Contains(t, out.String(), `"chain_1":{"subject":"CN=test-intermediate"`)
}

func TestNilInspectorIsRejected(t *testing.T) {
	address := startServer(t)
	_, err := dialConn(context.Background(), address, tcp.WithTLS(tcp.InspectServerCertificate(nil)))
	assert.Error(t, err)
}
