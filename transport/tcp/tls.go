package tcp

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
)

// Errors returned by [Dial], [Dialer] and [Listen] when the TLS options
// are invalid. They may be joined with other option errors, so test for
// them with [errors.Is].
var (
	// ErrInvalidTLSConfig is matched by every error caused by invalid TLS
	// options, including the more specific errors below, so that errors of
	// configuration can be told apart from errors of the network. Nothing
	// is dialed or listened on when it is returned.
	ErrInvalidTLSConfig = errors.New("invalid TLS configuration")
	// ErrNoServerCertificate means [WithServerTLS] was given no server
	// certificate.
	ErrNoServerCertificate = errors.New("server TLS needs a certificate")
	// ErrNoClientCAs means [RequireClientCert] was given without
	// [ClientCAsPEM] or [ClientCAsFiles].
	ErrNoClientCAs = errors.New("requiring client certificates needs client CAs")
	// ErrNoValidCertificates means PEM data or a file given as a trust source
	// or as client CAs contained no valid certificate.
	ErrNoValidCertificates = errors.New("no valid certificate found")
	// ErrMultipleClientCertificates means more than one client certificate was
	// given.
	ErrMultipleClientCertificates = errors.New("more than one client certificate given")
)

// ClientTLSOption configures the client side of TLS, for [WithTLS].
// Errors in the options, such as a file that cannot be read, are reported
// by [Dial], joined together.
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

// SkipVerify accepts any server certificate, without checking its chain or
// its name. It overrides the trust sources, such as [TrustPEM], which may
// still be given: the connection succeeds whether or not the certificate
// would pass. With [InspectServerCertificate], the certificate is still
// checked against them and the outcome reported, with Skipped set, so the
// inspector shows whether verification would have failed.
func SkipVerify() ClientTLSOption {
	return func(c *clientTLS) { c.skipVerify = true }
}

// TrustPEM verifies the server against the certificates in the given PEM
// data instead of the system roots. Any certificate in them is trusted,
// whether a root or an intermediate. Several sources add up. Each
// argument without a valid certificate is reported as
// [ErrNoValidCertificates].
func TrustPEM(pemData ...[]byte) ClientTLSOption {
	return func(c *clientTLS) {
		for i, data := range pemData {
			if !c.trust().AppendCertsFromPEM(data) {
				c.errs = append(c.errs, fmt.Errorf("tcp: %w in trusted PEM #%d", ErrNoValidCertificates, i))
			}
		}
	}
}

// TrustFiles is like [TrustPEM], with the PEM data read from the files at
// paths when dialing. A file that cannot be read or holds no valid
// certificate is reported as an error; the latter matches
// [ErrNoValidCertificates].
func TrustFiles(paths ...string) ClientTLSOption {
	return func(c *clientTLS) {
		for _, path := range paths {
			data, err := os.ReadFile(path)
			if err != nil {
				c.errs = append(c.errs, fmt.Errorf("tcp: read trusted certificates: %w", err))
				continue
			}
			if !c.trust().AppendCertsFromPEM(data) {
				c.errs = append(c.errs, fmt.Errorf("tcp: %w in %q", ErrNoValidCertificates, path))
			}
		}
	}
}

// TrustPool verifies the server against the certificates in pool instead
// of the system roots. The pool is copied, so later changes to it have no
// effect. A nil pool is an error, and so is TrustPool after another trust
// source; sources given after it add to the copy.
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

// ServerName verifies the server certificate against name and sends name
// as SNI, instead of the host of the address. Use it when the address
// differs from the name in the certificate, such as behind a proxy or when
// dialing an IP address.
func ServerName(name string) ClientTLSOption {
	return func(c *clientTLS) { c.serverName = name }
}

// ClientCertificate presents cert to the server, for mutual TLS. Only one
// client certificate may be given; another one is reported as
// [ErrMultipleClientCertificates].
func ClientCertificate(cert tls.Certificate) ClientTLSOption {
	return func(c *clientTLS) { c.setCert(cert, nil) }
}

// ClientCertificatePEM is like [ClientCertificate], with the certificate
// chain and private key parsed from PEM data. Invalid data is reported as
// an error.
func ClientCertificatePEM(certPEM, keyPEM []byte) ClientTLSOption {
	return func(c *clientTLS) { c.setCert(tls.X509KeyPair(certPEM, keyPEM)) }
}

// ClientCertificateFiles is like [ClientCertificatePEM], with the PEM data
// read from certFile and keyFile when dialing.
func ClientCertificateFiles(certFile, keyFile string) ClientTLSOption {
	return func(c *clientTLS) { c.setCert(tls.LoadX509KeyPair(certFile, keyFile)) }
}

func (c *clientTLS) setCert(cert tls.Certificate, err error) {
	if err != nil {
		c.errs = append(c.errs, fmt.Errorf("tcp: load client certificate: %w", err))
		return
	}
	if c.cert != nil {
		c.errs = append(c.errs, fmt.Errorf("tcp: %w", ErrMultipleClientCertificates))
		return
	}
	c.cert = &cert
}

// MinVersion sets the lowest TLS version accepted, such as
// [tls.VersionTLS13]. It defaults to [tls.VersionTLS12]; zero keeps the
// default.
func MinVersion(v uint16) ClientTLSOption {
	return func(c *clientTLS) { c.minVersion = v }
}

type configError struct{ err error }

func (e configError) Error() string   { return e.err.Error() }
func (e configError) Unwrap() []error { return []error{ErrInvalidTLSConfig, e.err} }

func invalidConfig(err error) error {
	if err == nil {
		return nil
	}
	return configError{err}
}

func buildClientTLS(opts []ClientTLSOption, address string) (*tls.Config, error) {
	c := &clientTLS{}
	for _, opt := range opts {
		opt(c)
	}
	if len(c.errs) > 0 {
		return nil, errors.Join(c.errs...)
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

// ServerTLSOption configures the server side of TLS, for [WithServerTLS].
// Errors in the options, such as a file that cannot be read, are reported
// by [Listen], joined together.
type ServerTLSOption func(*serverTLS)

type serverTLS struct {
	certs       []tls.Certificate
	clientCAs   *x509.CertPool
	requireCert bool
	minVersion  uint16
	errs        []error
}

// Certificate adds cert to the certificates the server presents. With
// several certificates, crypto/tls picks one for each client, based on
// the name the client asks for.
func Certificate(cert tls.Certificate) ServerTLSOption {
	return func(s *serverTLS) { s.certs = append(s.certs, cert) }
}

// CertificatePEM is like [Certificate], with the certificate chain and
// private key parsed from PEM data. Invalid data is reported as an error.
func CertificatePEM(certPEM, keyPEM []byte) ServerTLSOption {
	return func(s *serverTLS) { s.addCert(tls.X509KeyPair(certPEM, keyPEM)) }
}

// CertificateFiles is like [CertificatePEM], with the PEM data read from
// certFile and keyFile when [Listen] is called.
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

// ClientCAsPEM verifies client certificates against the certificates in
// the given PEM data. Without [RequireClientCert], clients may connect
// without a certificate, but one they present must verify. Several sources
// add up. PEM data without a valid certificate is reported as
// [ErrNoValidCertificates].
func ClientCAsPEM(pemData ...[]byte) ServerTLSOption {
	return func(s *serverTLS) {
		for i, data := range pemData {
			if !s.pool().AppendCertsFromPEM(data) {
				s.errs = append(s.errs, fmt.Errorf("tcp: %w in client CA PEM #%d", ErrNoValidCertificates, i))
			}
		}
	}
}

// ClientCAsFiles is like [ClientCAsPEM], with the PEM data read from the
// files at paths when [Listen] is called.
func ClientCAsFiles(paths ...string) ServerTLSOption {
	return func(s *serverTLS) {
		for _, path := range paths {
			data, err := os.ReadFile(path)
			if err != nil {
				s.errs = append(s.errs, fmt.Errorf("tcp: read client CAs: %w", err))
				continue
			}
			if !s.pool().AppendCertsFromPEM(data) {
				s.errs = append(s.errs, fmt.Errorf("tcp: %w in %q", ErrNoValidCertificates, path))
			}
		}
	}
}

// RequireClientCert makes the server refuse clients that do not present a
// valid certificate. It needs client CAs, from [ClientCAsPEM] or
// [ClientCAsFiles]; without them [Listen] fails with [ErrNoClientCAs].
func RequireClientCert() ServerTLSOption {
	return func(s *serverTLS) { s.requireCert = true }
}

// ServerMinVersion sets the lowest TLS version the server accepts, such as
// [tls.VersionTLS13]. It defaults to [tls.VersionTLS12]; zero keeps the
// default.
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
		return nil, fmt.Errorf("tcp: %w", ErrNoServerCertificate)
	}
	if s.requireCert && s.clientCAs == nil {
		return nil, fmt.Errorf("tcp: %w", ErrNoClientCAs)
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
