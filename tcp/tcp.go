package tcp

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"sync"
	"time"
)

const DefaultTimeout = 10 * time.Second

type Option func(*dialConfig)

type dialConfig struct {
	tls     []ClientTLSOption
	useTLS  bool
	timeout time.Duration
}

func WithTLS(opts ...ClientTLSOption) Option {
	return func(c *dialConfig) {
		c.useTLS = true
		c.tls = append(c.tls, opts...)
	}
}

func WithTimeout(d time.Duration) Option {
	return func(c *dialConfig) { c.timeout = d }
}

func Dial(ctx context.Context, address string, opts ...Option) (net.Conn, error) {
	cfg := dialConfig{timeout: DefaultTimeout}
	for _, opt := range opts {
		opt(&cfg)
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
		return nil, err
	}
	return (&tls.Dialer{Config: tlsCfg}).DialContext(ctx, "tcp", address)
}

func Dialer(address string, opts ...Option) func(context.Context) (io.ReadWriteCloser, error) {
	return func(ctx context.Context) (io.ReadWriteCloser, error) {
		conn, err := Dial(ctx, address, opts...)
		if err != nil {
			return nil, err
		}
		return conn, nil
	}
}

type ListenOption func(*listenConfig)

type listenConfig struct {
	tls       []ServerTLSOption
	useTLS    bool
	handshake time.Duration
}

func WithServerTLS(opts ...ServerTLSOption) ListenOption {
	return func(c *listenConfig) {
		c.useTLS = true
		c.tls = append(c.tls, opts...)
	}
}

func WithHandshakeTimeout(d time.Duration) ListenOption {
	return func(c *listenConfig) { c.handshake = d }
}

type Listener struct {
	ln        net.Listener
	tls       *tls.Config
	handshake time.Duration
}

func Listen(ctx context.Context, address string, opts ...ListenOption) (*Listener, error) {
	cfg := listenConfig{handshake: DefaultTimeout}
	for _, opt := range opts {
		opt(&cfg)
	}
	var tlsCfg *tls.Config
	if cfg.useTLS {
		var err error
		if tlsCfg, err = buildServerTLS(cfg.tls); err != nil {
			return nil, err
		}
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}
	return &Listener{ln: ln, tls: tlsCfg, handshake: cfg.handshake}, nil
}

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

func (l *Listener) Close() error {
	return l.ln.Close()
}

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
