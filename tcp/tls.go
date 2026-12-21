package tcp

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
)

var (
	ErrConflictingTrust    = errors.New("tcp: skip verify cannot be combined with a trust chain")
	ErrNoCertificate       = errors.New("tcp: server TLS needs a certificate")
	ErrNoClientCAs         = errors.New("tcp: requiring client certificates needs client CAs")
	ErrNoValidCerts        = errors.New("tcp: no valid certificate found")
	ErrMultipleClientCerts = errors.New("tcp: more than one client certificate given")
)

type ClientTLSOption func(*clientTLS)

type clientTLS struct {
	skipVerify bool
	roots      *x509.CertPool
	serverName string
	cert       *tls.Certificate
	minVersion uint16
	inspect    func(CertificateCheck)
	errs       []error
}

func (c *clientTLS) trust() *x509.CertPool {
	if c.roots == nil {
		c.roots = x509.NewCertPool()
	}
	return c.roots
}

func SkipVerify() ClientTLSOption {
	return func(c *clientTLS) { c.skipVerify = true }
}

func TrustPEM(pemData ...[]byte) ClientTLSOption {
	return func(c *clientTLS) {
		for i, data := range pemData {
			if !c.trust().AppendCertsFromPEM(data) {
				c.errs = append(c.errs, fmt.Errorf("%w in trusted PEM #%d", ErrNoValidCerts, i))
			}
		}
	}
}

func TrustFiles(paths ...string) ClientTLSOption {
	return func(c *clientTLS) {
		for _, path := range paths {
			data, err := os.ReadFile(path)
			if err != nil {
				c.errs = append(c.errs, fmt.Errorf("tcp: read trusted certificates: %w", err))
				continue
			}
			if !c.trust().AppendCertsFromPEM(data) {
				c.errs = append(c.errs, fmt.Errorf("%w in %q", ErrNoValidCerts, path))
			}
		}
	}
}

func TrustPool(pool *x509.CertPool) ClientTLSOption {
	return func(c *clientTLS) {
		if pool == nil {
			c.errs = append(c.errs, errors.New("tcp: nil trust pool"))
			return
		}
		if c.roots == nil {
			c.roots = pool.Clone()
			return
		}
		c.errs = append(c.errs, errors.New("tcp: a trust pool cannot be combined with other trust sources"))
	}
}

func ServerName(name string) ClientTLSOption {
	return func(c *clientTLS) { c.serverName = name }
}

func ClientCertificate(cert tls.Certificate) ClientTLSOption {
	return func(c *clientTLS) { c.setCert(cert, nil) }
}

func ClientCertificatePEM(certPEM, keyPEM []byte) ClientTLSOption {
	return func(c *clientTLS) { c.setCert(tls.X509KeyPair(certPEM, keyPEM)) }
}

func ClientCertificateFiles(certFile, keyFile string) ClientTLSOption {
	return func(c *clientTLS) { c.setCert(tls.LoadX509KeyPair(certFile, keyFile)) }
}

func (c *clientTLS) setCert(cert tls.Certificate, err error) {
	if err != nil {
		c.errs = append(c.errs, fmt.Errorf("tcp: load client certificate: %w", err))
		return
	}
	if c.cert != nil {
		c.errs = append(c.errs, ErrMultipleClientCerts)
		return
	}
	c.cert = &cert
}

func MinVersion(v uint16) ClientTLSOption {
	return func(c *clientTLS) { c.minVersion = v }
}

func buildClientTLS(opts []ClientTLSOption, address string) (*tls.Config, error) {
	c := &clientTLS{}
	for _, opt := range opts {
		opt(c)
	}
	if len(c.errs) > 0 {
		return nil, errors.Join(c.errs...)
	}
	if c.skipVerify && c.roots != nil {
		return nil, ErrConflictingTrust
	}
	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: c.skipVerify,
		RootCAs:            c.roots,
		ServerName:         c.serverName,
	}
	if c.minVersion != 0 {
		cfg.MinVersion = c.minVersion
	}
	if c.cert != nil {
		cfg.Certificates = []tls.Certificate{*c.cert}
	}
	if cfg.ServerName == "" {
		cfg.ServerName = hostOf(address)
	}
	c.installInspector(cfg)
	return cfg, nil
}

type ServerTLSOption func(*serverTLS)

type serverTLS struct {
	certs       []tls.Certificate
	clientCAs   *x509.CertPool
	requireCert bool
	minVersion  uint16
	errs        []error
}

func Certificate(cert tls.Certificate) ServerTLSOption {
	return func(s *serverTLS) { s.certs = append(s.certs, cert) }
}

func CertificatePEM(certPEM, keyPEM []byte) ServerTLSOption {
	return func(s *serverTLS) { s.addCert(tls.X509KeyPair(certPEM, keyPEM)) }
}

func CertificateFiles(certFile, keyFile string) ServerTLSOption {
	return func(s *serverTLS) { s.addCert(tls.LoadX509KeyPair(certFile, keyFile)) }
}

func (s *serverTLS) addCert(cert tls.Certificate, err error) {
	if err != nil {
		s.errs = append(s.errs, fmt.Errorf("tcp: load server certificate: %w", err))
		return
	}
	s.certs = append(s.certs, cert)
}

func (s *serverTLS) pool() *x509.CertPool {
	if s.clientCAs == nil {
		s.clientCAs = x509.NewCertPool()
	}
	return s.clientCAs
}

func ClientCAsPEM(pemData ...[]byte) ServerTLSOption {
	return func(s *serverTLS) {
		for i, data := range pemData {
			if !s.pool().AppendCertsFromPEM(data) {
				s.errs = append(s.errs, fmt.Errorf("%w in client CA PEM #%d", ErrNoValidCerts, i))
			}
		}
	}
}

func ClientCAsFiles(paths ...string) ServerTLSOption {
	return func(s *serverTLS) {
		for _, path := range paths {
			data, err := os.ReadFile(path)
			if err != nil {
				s.errs = append(s.errs, fmt.Errorf("tcp: read client CAs: %w", err))
				continue
			}
			if !s.pool().AppendCertsFromPEM(data) {
				s.errs = append(s.errs, fmt.Errorf("%w in %q", ErrNoValidCerts, path))
			}
		}
	}
}

func RequireClientCert() ServerTLSOption {
	return func(s *serverTLS) { s.requireCert = true }
}

func ServerMinVersion(v uint16) ServerTLSOption {
	return func(s *serverTLS) { s.minVersion = v }
}

func buildServerTLS(opts []ServerTLSOption) (*tls.Config, error) {
	s := &serverTLS{}
	for _, opt := range opts {
		opt(s)
	}
	if len(s.errs) > 0 {
		return nil, errors.Join(s.errs...)
	}
	if len(s.certs) == 0 {
		return nil, ErrNoCertificate
	}
	if s.requireCert && s.clientCAs == nil {
		return nil, ErrNoClientCAs
	}
	cfg := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: s.certs,
		ClientCAs:    s.clientCAs,
	}
	if s.minVersion != 0 {
		cfg.MinVersion = s.minVersion
	}
	switch {
	case s.requireCert:
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	case s.clientCAs != nil:
		cfg.ClientAuth = tls.VerifyClientCertIfGiven
	}
	return cfg, nil
}
