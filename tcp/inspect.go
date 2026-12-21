package tcp

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"log/slog"
	"net"
	"strconv"
)

type CertificateCheck struct {
	ServerName   string
	Certificates []*x509.Certificate
	Verified     bool
	Skipped      bool
	Err          error
}

func InspectServerCertificate(fn func(CertificateCheck)) ClientTLSOption {
	return func(c *clientTLS) {
		if fn == nil {
			c.errs = append(c.errs, errors.New("tcp: nil certificate inspector"))
			return
		}
		c.inspect = fn
	}
}

func (c *clientTLS) installInspector(cfg *tls.Config) {
	if c.inspect == nil {
		return
	}
	roots := cfg.RootCAs
	name := cfg.ServerName
	skip := cfg.InsecureSkipVerify
	inspect := c.inspect
	cfg.InsecureSkipVerify = true
	cfg.VerifyConnection = func(cs tls.ConnectionState) error {
		check := CertificateCheck{ServerName: name, Certificates: cs.PeerCertificates, Skipped: skip}
		if !skip {
			check.Err = verifyServer(cs.PeerCertificates, roots, name)
			check.Verified = check.Err == nil
		}
		inspect(check)
		return check.Err
	}
}

func verifyServer(certs []*x509.Certificate, roots *x509.CertPool, name string) error {
	if len(certs) == 0 {
		return &tls.CertificateVerificationError{Err: errors.New("tcp: server presented no certificate")}
	}
	intermediates := x509.NewCertPool()
	for _, cert := range certs[1:] {
		intermediates.AddCert(cert)
	}
	_, err := certs[0].Verify(x509.VerifyOptions{
		Roots:         roots,
		Intermediates: intermediates,
		DNSName:       name,
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	if err != nil {
		return &tls.CertificateVerificationError{UnverifiedCertificates: certs, Err: err}
	}
	return nil
}

func hostOf(address string) string {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return address
	}
	return host
}

func (c CertificateCheck) LogValue() slog.Value {
	attrs := []slog.Attr{
		slog.String("server_name", c.ServerName),
		slog.Bool("verified", c.Verified),
		slog.Bool("skipped", c.Skipped),
	}
	if c.Err != nil {
		attrs = append(attrs, slog.String("error", c.Err.Error()))
	}
	for i, cert := range c.Certificates {
		attrs = append(attrs, slog.Any(certKey(i), describe(cert)))
	}
	return slog.GroupValue(attrs...)
}

func certKey(i int) string {
	if i == 0 {
		return "certificate"
	}
	return "chain_" + strconv.Itoa(i)
}

func describe(cert *x509.Certificate) slog.Value {
	sum := sha256.Sum256(cert.Raw)
	ips := make([]string, len(cert.IPAddresses))
	for i, ip := range cert.IPAddresses {
		ips[i] = ip.String()
	}
	usages := make([]string, len(cert.ExtKeyUsage))
	for i, usage := range cert.ExtKeyUsage {
		usages[i] = extKeyUsageName(usage)
	}
	return slog.GroupValue(
		slog.String("subject", cert.Subject.String()),
		slog.String("issuer", cert.Issuer.String()),
		slog.Any("dns_names", cert.DNSNames),
		slog.Any("ip_addresses", ips),
		slog.Time("not_before", cert.NotBefore),
		slog.Time("not_after", cert.NotAfter),
		slog.String("serial", cert.SerialNumber.Text(16)),
		slog.Bool("is_ca", cert.IsCA),
		slog.Any("ext_key_usage", usages),
		slog.String("sha256", hex.EncodeToString(sum[:])),
	)
}

func extKeyUsageName(u x509.ExtKeyUsage) string {
	switch u {
	case x509.ExtKeyUsageAny:
		return "any"
	case x509.ExtKeyUsageServerAuth:
		return "server_auth"
	case x509.ExtKeyUsageClientAuth:
		return "client_auth"
	case x509.ExtKeyUsageCodeSigning:
		return "code_signing"
	case x509.ExtKeyUsageEmailProtection:
		return "email_protection"
	case x509.ExtKeyUsageTimeStamping:
		return "time_stamping"
	case x509.ExtKeyUsageOCSPSigning:
		return "ocsp_signing"
	default:
		return "other"
	}
}
