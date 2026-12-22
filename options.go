package ondari

import (
	"context"
	"io"
	"log/slog"
	"time"

	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
)

// Handler answers a request with a response. It is an alias of
// [mux.Handler]. Handlers given to [Serve] and [ServeConn] must be safe for
// concurrent calls and should return when ctx ends. An error returned by a
// handler goes to the [ErrorResponder], if any; otherwise it ends the channel
// the request came from.
type Handler = mux.Handler

// HandlerFunc is a function that implements [Handler]. It is an alias of
// [mux.HandlerFunc].
type HandlerFunc = mux.HandlerFunc

// ErrorResponder turns a handler error into a response for the peer. err is
// the error returned by the handler, after middleware, or [ErrHandlerPanicked]
// if it panicked. See [WithErrorResponder].
type ErrorResponder interface {
	RespondError(ctx context.Context, request []byte, err error) []byte
}

// ErrorResponderFunc is a function that implements [ErrorResponder].
type ErrorResponderFunc func(ctx context.Context, request []byte, err error) []byte

// RespondError calls f(ctx, request, err).
func (f ErrorResponderFunc) RespondError(ctx context.Context, request []byte, err error) []byte {
	return f(ctx, request, err)
}

// Option configures both clients and servers, and can be passed wherever a
// [ClientOption] or a [ServeOption] is expected.
type Option interface {
	ClientOption
	ServeOption
}

// ClientOption configures a client created by [NewClient] or [Connect]. Every
// [Option] is a ClientOption.
type ClientOption interface {
	applyClient(*clientSettings)
}

// ServeOption configures [Serve] and [ServeConn]. Every [Option] is a
// ServeOption.
type ServeOption interface {
	applyServe(*serveSettings)
}

type settings struct {
	protocol   Protocol
	logger     *slog.Logger
	observers  []framing.Observer
	middleware []Middleware
	idle       time.Duration
}

func (s *settings) log() *slog.Logger {
	if s.logger != nil {
		return s.logger
	}
	return slog.New(slog.DiscardHandler)
}

func (s *settings) link(channel io.ReadWriteCloser) mux.Link {
	return s.linkWithLimit(channel, 0)
}

func (s *settings) linkWithLimit(channel io.ReadWriteCloser, maxInFlight int) mux.Link {
	return mux.Link{
		Conn:        channel,
		Framer:      framing.Observe(s.protocol.framing, s.observers...).NewFramer(channel),
		Logger:      s.logger,
		MaxInFlight: maxInFlight,
	}
}

type clientSettings struct {
	settings
	requestTimeout time.Duration
	reconnect      bool
	backoff        Backoff
}

type serveSettings struct {
	settings
	errorResponder ErrorResponder
	maxHandlers    int
	maxChannels    int
}

func (s *serveSettings) link(channel io.ReadWriteCloser) mux.Link {
	return s.linkWithLimit(channel, s.maxHandlers)
}

func newClientSettings(protocol Protocol, opts []ClientOption) *clientSettings {
	s := &clientSettings{}
	s.protocol = protocol
	for _, opt := range opts {
		opt.applyClient(s)
	}
	return s
}

func newServeSettings(protocol Protocol, opts []ServeOption) *serveSettings {
	s := &serveSettings{}
	s.protocol = protocol
	for _, opt := range opts {
		opt.applyServe(s)
	}
	return s
}

type sharedOption func(*settings)

func (o sharedOption) applyClient(s *clientSettings) { o(&s.settings) }
func (o sharedOption) applyServe(s *serveSettings)   { o(&s.settings) }

type clientOption func(*clientSettings)

func (o clientOption) applyClient(s *clientSettings) { o(s) }

type serveOption func(*serveSettings)

func (o serveOption) applyServe(s *serveSettings) { o(s) }

// WithLogger sets the logger for connection events, failures and recovered
// panics. By default, and when l is nil, nothing is logged.
func WithLogger(l *slog.Logger) Option {
	return sharedOption(func(s *settings) { s.logger = l })
}

// WithObserver adds observers that receive every frame read or written, in
// both directions, tags included. Repeated uses add up. Observers must be safe
// for concurrent calls and return quickly.
func WithObserver(observers ...framing.Observer) Option {
	return sharedOption(func(s *settings) { s.observers = append(s.observers, observers...) })
}

// WithRequestTimeout limits every [Client.Send] call to d, in addition to the
// deadline of its context. Zero or a negative d, the default, sets no limit.
func WithRequestTimeout(d time.Duration) ClientOption {
	return clientOption(func(s *clientSettings) { s.requestTimeout = d })
}

// WithIdleTimeout closes a channel that had no request in flight for d. Zero
// or a negative d, the default, disables it.
//
// On a client, the clock starts when the channel opens and stops while any
// request is in flight. Afterwards requests fail with [ErrIdle]; with
// [WithReconnect], the next request opens a new channel without waiting for
// the backoff. On a server, it applies to each channel on its own, between
// handler calls, and [ServeConn] returns [ErrIdle].
func WithIdleTimeout(d time.Duration) Option {
	return sharedOption(func(s *settings) { s.idle = d })
}

// WithReconnect makes a client from [Connect] replace a broken or idle channel
// on the next request. After a failed Open, requests fail with [ErrUnavailable]
// until the delay given by b ends; a nil b opens again on every request.
// [NewClient] fails with [ErrNeedsOpener] when given this option.
func WithReconnect(b Backoff) ClientOption {
	return clientOption(func(s *clientSettings) {
		s.reconnect = true
		s.backoff = b
	})
}

// WithMaxConcurrentHandlers limits how many handlers run at once on each
// channel; once n run, the channel stops being read until one returns. Zero,
// the default, sets no limit. How the limit is applied is up to the mux
// strategy.
func WithMaxConcurrentHandlers(n int) ServeOption {
	return serveOption(func(s *serveSettings) { s.maxHandlers = n })
}

// WithMaxChannels limits how many channels [Serve] serves at once; once n are
// open, Serve stops calling Accept until one of them closes. Zero, the
// default, sets no limit. It has no effect on [ServeConn].
func WithMaxChannels(n int) ServeOption {
	return serveOption(func(s *serveSettings) { s.maxChannels = n })
}

// WithErrorResponder sends the response returned by r to the peer whenever a
// handler fails or panics, instead of ending the channel. Without it, a handler
// error is logged and ends the channel it came from.
func WithErrorResponder(r ErrorResponder) ServeOption {
	return serveOption(func(s *serveSettings) { s.errorResponder = r })
}

// ClientExtension is embedded by option types defined in other packages, such
// as the dial options of a transport, so that they can be given among the
// [ClientOption] values of a call. Clients ignore them: the function that
// receives the options picks out its own.
type ClientExtension struct{}

func (ClientExtension) applyClient(*clientSettings) {}

// ServeExtension is embedded by option types defined in other packages, such
// as the listen options of a transport, so that they can be given among the
// [ServeOption] values of a call. Servers ignore them: the function that
// receives the options picks out its own.
type ServeExtension struct{}

func (ServeExtension) applyServe(*serveSettings) {}

// SplitClientOptions separates the options of type T, defined by another
// package with [ClientExtension], from the rest, keeping their order.
func SplitClientOptions[T ClientOption](opts []ClientOption) (own []T, rest []ClientOption) {
	for _, opt := range opts {
		if o, ok := opt.(T); ok {
			own = append(own, o)
		} else {
			rest = append(rest, opt)
		}
	}
	return own, rest
}

// SplitServeOptions separates the options of type T, defined by another
// package with [ServeExtension], from the rest, keeping their order.
func SplitServeOptions[T ServeOption](opts []ServeOption) (own []T, rest []ServeOption) {
	for _, opt := range opts {
		if o, ok := opt.(T); ok {
			own = append(own, o)
		} else {
			rest = append(rest, opt)
		}
	}
	return own, rest
}
