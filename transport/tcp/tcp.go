package tcp

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"sync"
	"time"

	"github.com/mniak/ondari"
)

// DefaultTimeout is how long [Dial] and [Dialer] wait to connect and finish the
// TLS handshake, and how long a connection accepted by a TLS [Listener] has to
// finish its handshake, unless [WithTimeout] or [WithHandshakeTimeout] say
// otherwise.
const DefaultTimeout = 10 * time.Second

// Option configures [Dial] and [Dialer]: how each TCP connection is opened.
// It is an ondari.ClientOption, so it is given to Dial among the options of
// the client.
type Option struct {
	ondari.ClientExtension
	apply func(*dialConfig)
}

type dialConfig struct {
	tls     []ClientTLSOption
	useTLS  bool
	timeout time.Duration
}

// WithTLS makes [Dial] and [Dialer] use TLS, configured by opts. Without
// options the server is verified against the system roots and the host of the
// address, with TLS 1.2 as the minimum version. Using WithTLS more than once
// enables TLS once and applies the options of every call, in order.
func WithTLS(opts ...ClientTLSOption) Option {
	return Option{apply: func(c *dialConfig) {
		c.useTLS = true
		c.tls = append(c.tls, opts...)
	}}
}

// WithTimeout sets how long each dial may take to connect and, with TLS, to
// finish the handshake. It defaults to [DefaultTimeout]. Zero or a negative
// duration disables the timeout, leaving only the context. The timeout
// only applies while dialing, not to the connection afterwards.
func WithTimeout(d time.Duration) Option {
	return Option{apply: func(c *dialConfig) { c.timeout = d }}
}

// Dial connects to address, a "host:port" pair, and returns a client that
// speaks protocol over the connection. opts holds both the options of the
// client, such as ondari.WithReconnect, and the [Option] values that
// configure the TCP connection, such as [WithTLS].
//
// Dial is ondari.Connect with a [Dialer], so ondari.WithReconnect makes the
// client dial address again, with the same options, when the connection
// breaks. Dial fails like ondari.Connect does: when the first connection
// cannot be made (see [Dialer.Dial]) or the protocol is invalid.
func Dial(ctx context.Context, address string, protocol ondari.Protocol, opts ...ondari.ClientOption) (*ondari.Client, error) {
	dialOpts, clientOpts := ondari.SplitClientOptions[Option](opts)
	return ondari.Connect(ctx, NewDialer(address, dialOpts...), protocol, clientOpts...)
}

// DialTLS is [Dial] over TLS, configured by tlsOpts, with the default
// timeout. It is the same as Dial with [WithTLS](tlsOpts...).
func DialTLS(ctx context.Context, address string, protocol ondari.Protocol, tlsOpts ...ClientTLSOption) (*ondari.Client, error) {
	return Dial(ctx, address, protocol, WithTLS(tlsOpts...))
}

func dial(ctx context.Context, address string, opts ...Option) (net.Conn, error) {
	cfg := dialConfig{timeout: DefaultTimeout}
	for _, opt := range opts {
		opt.apply(&cfg)
	}
	if cfg.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.timeout)
		defer cancel()
	}
	if !cfg.useTLS {
		return (&net.Dialer{}).DialContext(ctx, "tcp", address)
	}
	tlsCfg, err := buildClientTLS(cfg.tls, address)
	if err != nil {
		return nil, invalidConfig(err)
	}
	return (&tls.Dialer{Config: tlsCfg}).DialContext(ctx, "tcp", address)
}

// Dialer opens TCP connections to Address with Options. It implements
// ondari.Opener, so it can be given to ondari.Connect to open and reopen
// connections. The options are applied again on every dial, so files given to
// TLS options are read again each time. A Dialer is safe for concurrent use as
// long as its fields are not changed.
type Dialer struct {
	Address string
	Options []Option
}

// NewDialer returns a [Dialer] for address with opts.
func NewDialer(address string, opts ...Option) *Dialer {
	return &Dialer{Address: address, Options: opts}
}

// Dial connects to the address of d over TCP and returns the connection, a
// net.Conn, ready to be used as a channel. With [WithTLS] the TLS handshake
// is complete when Dial returns, and the connection is a *tls.Conn.
//
// Dial fails when ctx ends, when the timeout passes (see [WithTimeout]),
// when the connection or the handshake fails, or when the TLS options are
// invalid; in the last case nothing is dialed and the errors of every
// invalid option are joined. It returns either a connection or an error,
// never a nil connection without an error.
func (d *Dialer) Dial(ctx context.Context) (io.ReadWriteCloser, error) {
	conn, err := dial(ctx, d.Address, d.Options...)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

// Open calls [Dialer.Dial]. With it, a Dialer implements ondari.Opener.
func (d *Dialer) Open(ctx context.Context) (io.ReadWriteCloser, error) {
	return d.Dial(ctx)
}

// ListenOption configures [Listen]: how connections are accepted. It is an
// ondari.ServeOption, so it is given to [Serve] among the options of the
// server.
type ListenOption struct {
	ondari.ServeExtension
	apply func(*listenConfig)
}

type listenConfig struct {
	tls       []ServerTLSOption
	useTLS    bool
	handshake time.Duration
}

// WithServerTLS makes the [Listener] serve TLS, configured by opts. A
// certificate is required (see [Certificate]). The minimum version is TLS
// 1.2 unless [ServerMinVersion] says otherwise. Using WithServerTLS more
// than once enables TLS once and applies the options of every call, in
// order.
func WithServerTLS(opts ...ServerTLSOption) ListenOption {
	return ListenOption{apply: func(c *listenConfig) {
		c.useTLS = true
		c.tls = append(c.tls, opts...)
	}}
}

// WithHandshakeTimeout sets how long a connection accepted by a TLS
// [Listener] has to finish its handshake. It defaults to
// [DefaultTimeout]. Zero or a negative duration disables the timeout. It
// has no effect without [WithServerTLS].
func WithHandshakeTimeout(d time.Duration) ListenOption {
	return ListenOption{apply: func(c *listenConfig) { c.handshake = d }}
}

// Listener accepts TCP connections, with or without TLS. It satisfies the
// acceptor expected by ondari.Serve. It is safe for concurrent use, and
// [Listener.Close] unblocks a pending [Listener.Accept]. Create one with
// [Listen].
type Listener struct {
	ln        net.Listener
	tls       *tls.Config
	handshake time.Duration
}

// Listen listens for TCP connections on address, such as ":1500" or
// "127.0.0.1:0", using ctx only while setting up the listener. With
// [WithServerTLS], the TLS options are checked before listening, and their
// errors are returned joined, together with [ErrNoServerCertificate] or
// [ErrNoClientCAs] when applicable.
func Listen(ctx context.Context, address string, opts ...ListenOption) (*Listener, error) {
	cfg := listenConfig{handshake: DefaultTimeout}
	for _, opt := range opts {
		opt.apply(&cfg)
	}
	var tlsCfg *tls.Config
	if cfg.useTLS {
		var err error
		if tlsCfg, err = buildServerTLS(cfg.tls); err != nil {
			return nil, invalidConfig(err)
		}
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}
	return &Listener{ln: ln, tls: tlsCfg, handshake: cfg.handshake}, nil
}

// Accept waits for the next connection and returns it. Without TLS the
// connection is a net.Conn.
//
// With TLS, Accept returns without waiting for the handshake, so a slow
// client never holds back other connections. The handshake runs on the
// first Read or Write of the connection and must finish within the
// handshake timeout (see [WithHandshakeTimeout]); if it fails, that Read or
// Write and every later one return its error. The returned value is a
// net.Conn wrapping a *tls.Conn.
//
// After [Listener.Close], Accept returns an error that matches
// [net.ErrClosed].
func (l *Listener) Accept() (io.ReadWriteCloser, error) {
	conn, err := l.ln.Accept()
	if err != nil {
		return nil, err
	}
	if l.tls == nil {
		return conn, nil
	}
	return &serverConn{Conn: tls.Server(conn, l.tls), timeout: l.handshake}, nil
}

// Close stops listening and unblocks pending calls to [Listener.Accept].
// Connections already accepted are not closed.
func (l *Listener) Close() error {
	return l.ln.Close()
}

// Addr returns the address the listener is bound to, which reveals the
// port chosen when listening on port 0.
func (l *Listener) Addr() net.Addr {
	return l.ln.Addr()
}

type serverConn struct {
	*tls.Conn
	timeout time.Duration
	once    sync.Once
	err     error
}

func (c *serverConn) handshake() error {
	c.once.Do(func() {
		if c.timeout > 0 {
			_ = c.Conn.SetDeadline(time.Now().Add(c.timeout))
		}
		c.err = c.Conn.Handshake()
		if c.timeout > 0 && c.err == nil {
			_ = c.Conn.SetDeadline(time.Time{})
		}
	})
	return c.err
}

func (c *serverConn) Read(p []byte) (int, error) {
	if err := c.handshake(); err != nil {
		return 0, err
	}
	return c.Conn.Read(p)
}

func (c *serverConn) Write(p []byte) (int, error) {
	if err := c.handshake(); err != nil {
		return 0, err
	}
	return c.Conn.Write(p)
}

// Serve listens on address and serves every connection with handler,
// speaking protocol, until ctx ends. opts holds both the options of the
// server, such as ondari.WithErrorResponder, and the [ListenOption] values
// that configure the listener, such as [WithServerTLS].
//
// Serve is [Listen] followed by ondari.Serve, which closes the listener and
// every connection before returning. It fails at once if Listen fails, and
// otherwise returns what ondari.Serve returns: the error of ctx when ctx
// ends.
func Serve(ctx context.Context, address string, handler ondari.Handler, protocol ondari.Protocol, opts ...ondari.ServeOption) error {
	listenOpts, serveOpts := ondari.SplitServeOptions[ListenOption](opts)
	ln, err := Listen(ctx, address, listenOpts...)
	if err != nil {
		return err
	}
	return ondari.Serve(ctx, ln, handler, protocol, serveOpts...)
}

// ServeTLS is [Serve] over TLS, configured by tlsOpts, with the default
// handshake timeout. It is the same as Serve with [WithServerTLS](tlsOpts...).
func ServeTLS(ctx context.Context, address string, handler ondari.Handler, protocol ondari.Protocol, tlsOpts ...ServerTLSOption) error {
	return Serve(ctx, address, handler, protocol, WithServerTLS(tlsOpts...))
}
