// Package unix opens channels over Unix domain sockets.
//
// [Dial] connects and returns an ondari client, and [Serve] listens and serves
// with ondari.Serve:
//
//	client, err := unix.Dial(ctx, "/run/app.sock", protocol)
//	err := unix.Serve(ctx, "/run/app.sock", handler, protocol)
//
// The pieces are also available on their own: [NewDialer] returns a [Dialer]
// that implements ondari.Opener, and [Listen] returns a [Listener] that
// implements ondari.Acceptor.
//
// On Linux, a path starting with "@" names a socket in the abstract
// namespace, which leaves no file behind.
package unix

import (
	"context"
	"io"
	"net"
	"time"

	"github.com/mniak/ondari"
)

// DefaultTimeout is how long [Dial] and [Dialer] wait to connect, unless
// [WithTimeout] says otherwise.
const DefaultTimeout = 10 * time.Second

// Option configures [Dial] and [Dialer]. It is an ondari.ClientOption, so it
// is given to Dial among the options of the client.
type Option struct {
	ondari.ClientExtension
	apply func(*dialConfig)
}

type dialConfig struct {
	timeout time.Duration
}

// WithTimeout sets how long each dial may take to connect. It defaults to
// [DefaultTimeout]. Zero or a negative duration leaves only the context.
func WithTimeout(d time.Duration) Option {
	return Option{apply: func(c *dialConfig) { c.timeout = d }}
}

// Dialer opens connections to the socket at Path. It implements
// ondari.Opener, so it can be given to ondari.Connect to open and reopen
// connections.
type Dialer struct {
	Path    string
	Options []Option
}

// NewDialer returns a [Dialer] for the socket at path with opts.
func NewDialer(path string, opts ...Option) *Dialer {
	return &Dialer{Path: path, Options: opts}
}

// Dial connects to the socket of d and returns the connection, a net.Conn.
func (d *Dialer) Dial(ctx context.Context) (io.ReadWriteCloser, error) {
	cfg := dialConfig{timeout: DefaultTimeout}
	for _, opt := range d.Options {
		opt.apply(&cfg)
	}
	if cfg.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.timeout)
		defer cancel()
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", d.Path)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

// Open calls [Dialer.Dial]. With it, a Dialer implements ondari.Opener.
func (d *Dialer) Open(ctx context.Context) (io.ReadWriteCloser, error) {
	return d.Dial(ctx)
}

// Dial connects to the socket at path and returns a client that speaks
// protocol over the connection. opts mixes the options of the client with
// the [Option] values of this package. It is ondari.Connect with a [Dialer],
// so ondari.WithReconnect makes the client dial again when the connection
// breaks.
func Dial(ctx context.Context, path string, protocol ondari.Protocol, opts ...ondari.ClientOption) (*ondari.Client, error) {
	dialOpts, clientOpts := ondari.SplitClientOptions[Option](opts)
	return ondari.Connect(ctx, NewDialer(path, dialOpts...), protocol, clientOpts...)
}

// Listener accepts connections on a Unix domain socket. It satisfies the
// acceptor expected by ondari.Serve. Create one with [Listen].
type Listener struct {
	ln *net.UnixListener
}

// Listen listens on the socket at path, using ctx only while setting up the
// listener. The socket file is removed when the listener is closed.
func Listen(ctx context.Context, path string) (*Listener, error) {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "unix", path)
	if err != nil {
		return nil, err
	}
	return &Listener{ln: ln.(*net.UnixListener)}, nil
}

// Accept waits for the next connection and returns it, a net.Conn. After
// [Listener.Close], it returns an error that matches net.ErrClosed.
func (l *Listener) Accept() (io.ReadWriteCloser, error) {
	conn, err := l.ln.Accept()
	if err != nil {
		return nil, err
	}
	return conn, nil
}

// Close stops listening, unblocks pending calls to [Listener.Accept] and
// removes the socket file. Connections already accepted are not closed.
func (l *Listener) Close() error {
	return l.ln.Close()
}

// Addr returns the address the listener is bound to.
func (l *Listener) Addr() net.Addr {
	return l.ln.Addr()
}

// Serve listens on the socket at path and serves every connection with
// handler, speaking protocol, until ctx ends. It is [Listen] followed by
// ondari.Serve.
func Serve(ctx context.Context, path string, handler ondari.Handler, protocol ondari.Protocol, opts ...ondari.ServeOption) error {
	ln, err := Listen(ctx, path)
	if err != nil {
		return err
	}
	return ondari.Serve(ctx, ln, handler, protocol, opts...)
}
