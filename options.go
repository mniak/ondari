package ondari

import (
	"context"
	"io"
	"log/slog"
	"time"

	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
)

type Handler = mux.Handler

type ErrorResponder func(ctx context.Context, request []byte, err error) []byte

type Option interface {
	ClientOption
	ServeOption
}

type ClientOption interface {
	applyClient(*clientSettings)
}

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
		Framer:      framing.Observe(s.framing, s.observers...)(channel),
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

func WithFraming(f framing.Factory) Option {
	return sharedOption(func(s *settings) { s.framing = f })
}

func WithMux(m mux.Strategy) Option {
	return sharedOption(func(s *settings) { s.mux = m })
}

func WithLogger(l *slog.Logger) Option {
	return sharedOption(func(s *settings) { s.logger = l })
}

func WithObserver(observers ...framing.Observer) Option {
	return sharedOption(func(s *settings) { s.observers = append(s.observers, observers...) })
}

func WithRequestTimeout(d time.Duration) ClientOption {
	return clientOption(func(s *clientSettings) { s.requestTimeout = d })
}

func WithIdleTimeout(d time.Duration) Option {
	return sharedOption(func(s *settings) { s.idle = d })
}

func WithReconnect(b Backoff) ClientOption {
	return clientOption(func(s *clientSettings) {
		s.reconnect = true
		s.backoff = b
	})
}

func WithMaxConcurrentHandlers(n int) ServeOption {
	return serveOption(func(s *serveSettings) { s.maxHandlers = n })
}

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

func Options(opts ...Option) Option {
	return options(append([]Option(nil), opts...))
}
