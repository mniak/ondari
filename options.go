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
	framing    framing.Factory
	mux        mux.Strategy
	logger     *slog.Logger
	observers  []framing.Observer
	middleware []Middleware
	idle       time.Duration
}

func (s *settings) defaults() {
	s.framing = framing.Raw(0)
	s.mux = mux.Sequential()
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
		Framer:      framing.Observe(s.framing, s.observers...).NewFramer(channel),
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

func newClientSettings(opts []ClientOption) *clientSettings {
	s := &clientSettings{}
	s.defaults()
	for _, opt := range opts {
		opt.applyClient(s)
	}
	return s
}

func newServeSettings(opts []ServeOption) *serveSettings {
	s := &serveSettings{}
	s.defaults()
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

// WithFraming sets how messages are delimited on the channel. The default is
// [framing.Raw] with a zero buffer size. A nil factory makes [NewClient],
// [Connect], [Serve] and [ServeConn] fail.
func WithFraming(f framing.Factory) Option {
	return sharedOption(func(s *settings) { s.framing = f })
}

// WithMux sets how responses are matched to requests. The default is
// [mux.Sequential]. A nil strategy makes [NewClient], [Connect], [Serve] and
// [ServeConn] fail.
func WithMux(m mux.Strategy) Option {
	return sharedOption(func(s *settings) { s.mux = m })
}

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

// WithReconnect makes a client from [Connect] replace a broken or idle channel on
// the next request. After a failed Open, requests fail with [ErrUnavailable]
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

type options []Option

func (o options) applyClient(s *clientSettings) {
	for _, opt := range o {
		opt.applyClient(s)
	}
}

func (o options) applyServe(s *serveSettings) {
	for _, opt := range o {
		opt.applyServe(s)
	}
}

// Options groups opts into a single [Option], applied in order, so that one
// value can describe a protocol for both clients and servers. Options can be
// nested, and later options override earlier ones.
func Options(opts ...Option) Option {
	return options(append([]Option(nil), opts...))
}

type clientOptions []ClientOption

func (o clientOptions) applyClient(s *clientSettings) {
	for _, opt := range o {
		opt.applyClient(s)
	}
}

// ClientOptions groups opts into a single [ClientOption], applied in order.
// It joins a protocol from [Options] with options that only clients take,
// such as [WithReconnect], where a single ClientOption is expected.
func ClientOptions(opts ...ClientOption) ClientOption {
	return clientOptions(append([]ClientOption(nil), opts...))
}

type serveOptions []ServeOption

func (o serveOptions) applyServe(s *serveSettings) {
	for _, opt := range o {
		opt.applyServe(s)
	}
}

// ServeOptions groups opts into a single [ServeOption], applied in order. It
// joins a protocol from [Options] with options that only servers take, such
// as [WithErrorResponder], where a single ServeOption is expected.
func ServeOptions(opts ...ServeOption) ServeOption {
	return serveOptions(append([]ServeOption(nil), opts...))
}
