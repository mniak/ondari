// Package websocket opens channels over WebSocket connections.
//
// It lives in its own module so the ondari module keeps no dependencies.
//
// Each write becomes one binary WebSocket message, and reads return the bytes
// of the messages as a stream, so any ondari framing works on top.
//
// [Dial] connects and returns an ondari client. [Handler] serves the protocol
// from an http.Handler, so it can be mounted next to other routes, and
// [Serve] runs an HTTP server with it:
//
//	client, err := websocket.Dial(ctx, "ws://server.example/rpc", protocol)
//
//	http.Handle("/rpc", websocket.Handler(handler, protocol))
//	err := websocket.Serve(ctx, ":8080", handler, protocol)
package websocket

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/coder/websocket"
	"github.com/mniak/ondari"
)

// DefaultReadLimit is the largest message accepted, in bytes, unless
// [WithReadLimit] says otherwise.
const DefaultReadLimit = 1 << 20

// Option configures [Dial], [Dialer], [Handler] and [Serve]. It is both an
// ondari.ClientOption and an ondari.ServeOption, so it is given to Dial and
// Serve among the options of the client or server.
type Option struct {
	ondari.ClientExtension
	ondari.ServeExtension
	apply func(*config)
}

type config struct {
	header       http.Header
	subprotocols []string
	readLimit    int64
	httpClient   *http.Client
	origins      []string
	onError      func(error)
}

func newConfig(opts []Option) config {
	c := config{readLimit: DefaultReadLimit}
	for _, opt := range opts {
		opt.apply(&c)
	}
	return c
}

// WithHeader adds HTTP headers to the handshake request of the client.
func WithHeader(h http.Header) Option {
	return Option{apply: func(c *config) {
		if c.header == nil {
			c.header = http.Header{}
		}
		for k, vs := range h {
			for _, v := range vs {
				c.header.Add(k, v)
			}
		}
	}}
}

// WithSubprotocols sets the WebSocket subprotocols offered by the client or
// accepted by the server.
func WithSubprotocols(names ...string) Option {
	return Option{apply: func(c *config) { c.subprotocols = append(c.subprotocols, names...) }}
}

// WithReadLimit sets the largest message accepted, in bytes. A negative
// value removes the limit.
func WithReadLimit(n int64) Option {
	return Option{apply: func(c *config) { c.readLimit = n }}
}

// WithHTTPClient sets the HTTP client used by the handshake of the client,
// for custom TLS or proxies.
func WithHTTPClient(client *http.Client) Option {
	return Option{apply: func(c *config) { c.httpClient = client }}
}

// WithOriginPatterns lets the server accept handshakes from these origins,
// in addition to the host of the request itself.
func WithOriginPatterns(patterns ...string) Option {
	return Option{apply: func(c *config) { c.origins = append(c.origins, patterns...) }}
}

// WithErrorHandler makes [Handler] report the errors of failed handshakes
// and of connections that ended with an error other than a normal close.
func WithErrorHandler(fn func(error)) Option {
	return Option{apply: func(c *config) { c.onError = fn }}
}

func netConn(conn *websocket.Conn, readLimit int64) net.Conn {
	conn.SetReadLimit(readLimit)
	return websocket.NetConn(context.Background(), conn, websocket.MessageBinary)
}

// Dialer opens WebSocket connections to URL. It implements ondari.Opener.
type Dialer struct {
	URL     string
	Options []Option
}

// NewDialer returns a [Dialer] for url, such as "ws://host/path" or
// "wss://host/path", with opts.
func NewDialer(url string, opts ...Option) *Dialer {
	return &Dialer{URL: url, Options: opts}
}

// Dial connects and returns the connection as a net.Conn.
func (d *Dialer) Dial(ctx context.Context) (io.ReadWriteCloser, error) {
	cfg := newConfig(d.Options)
	conn, _, err := websocket.Dial(ctx, d.URL, &websocket.DialOptions{
		HTTPClient:   cfg.httpClient,
		HTTPHeader:   cfg.header,
		Subprotocols: cfg.subprotocols,
	})
	if err != nil {
		return nil, err
	}
	return netConn(conn, cfg.readLimit), nil
}

// Open calls [Dialer.Dial]. With it, a Dialer implements ondari.Opener.
func (d *Dialer) Open(ctx context.Context) (io.ReadWriteCloser, error) {
	return d.Dial(ctx)
}

// Dial connects to url and returns a client that speaks protocol over the
// connection. It is ondari.Connect with a [Dialer].
func Dial(ctx context.Context, url string, protocol ondari.Protocol, opts ...ondari.ClientOption) (*ondari.Client, error) {
	wsOpts, clientOpts := ondari.SplitClientOptions[Option](opts)
	return ondari.Connect(ctx, NewDialer(url, wsOpts...), protocol, clientOpts...)
}

// Handler returns an http.Handler that upgrades each request to a WebSocket and
// serves handler on it, speaking protocol, with ondari.ServeConn. opts mixes
// the options of the server with the [Option] values of this package. The
// connection lasts until the client closes it or the request context ends.
func Handler(handler ondari.Handler, protocol ondari.Protocol, opts ...ondari.ServeOption) http.Handler {
	wsOpts, serveOpts := ondari.SplitServeOptions[Option](opts)
	cfg := newConfig(wsOpts)
	report := func(err error) {
		if cfg.onError != nil && err != nil {
			cfg.onError(err)
		}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			Subprotocols:   cfg.subprotocols,
			OriginPatterns: cfg.origins,
		})
		if err != nil {
			report(err)
			return
		}
		err = ondari.ServeConn(r.Context(), netConn(conn, cfg.readLimit), handler, protocol, serveOpts...)
		if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, context.Canceled) &&
			websocket.CloseStatus(err) != websocket.StatusNormalClosure {
			report(err)
		}
	})
}

// Serve listens on address and serves handler, speaking protocol, on every
// WebSocket connection, whatever the path, until ctx ends. Ending ctx closes
// the listener and every connection.
func Serve(ctx context.Context, address string, handler ondari.Handler, protocol ondari.Protocol, opts ...ondari.ServeOption) error {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", address)
	if err != nil {
		return err
	}
	return ServeListener(ctx, ln, handler, protocol, opts...)
}

// ServeListener is [Serve] on a listener that is already open. It closes
// ln before returning.
func ServeListener(ctx context.Context, ln net.Listener, handler ondari.Handler, protocol ondari.Protocol, opts ...ondari.ServeOption) error {
	srv := &http.Server{
		Handler:           Handler(handler, protocol, opts...),
		BaseContext:       func(net.Listener) context.Context { return ctx },
		ReadHeaderTimeout: 10 * time.Second,
	}
	stop := context.AfterFunc(ctx, func() { _ = srv.Close() })
	defer stop()
	err := srv.Serve(ln)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}
