package ondari

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/mniak/ondari/mux"
)

var (
	// ErrNotSent is wrapped by every error from [Client.Send] for a request that
	// was never written to the channel, so sending it again is safe. It is the
	// same value as [mux.ErrNotSent].
	ErrNotSent = mux.ErrNotSent
	// ErrNoResponse is wrapped by every error from [Client.Send] for a request
	// that was written, or whose writing started, but got no response, because
	// the context ended or the channel broke. The peer may have acted on it. It is
	// the same value as [mux.ErrNoResponse].
	ErrNoResponse = mux.ErrNoResponse
	// ErrChannelBusy is wrapped, together with [ErrNotSent] and the error of the
	// context, by errors from [Client.Send] for a request whose context ended
	// while it waited for its turn, because the channel was busy with other
	// requests of this client, for example behind a slow request with
	// [mux.Sequential]. It says nothing about the peer, and the channel is not
	// affected. It is the same value as [mux.ErrChannelBusy].
	ErrChannelBusy = mux.ErrChannelBusy
	// ErrClosed reports that the client or its channel was closed. [Client.Send]
	// returns it wrapped in [ErrNotSent] after [Client.Close], and [Client.Err]
	// returns it after Close. It is the same value as [mux.ErrClosed].
	ErrClosed = mux.ErrClosed
	// ErrIdle reports that a channel was closed by [WithIdleTimeout]. On a
	// client without reconnection, [Client.Send] returns it wrapped in [ErrNotSent];
	// [ServeConn] returns it when its channel was closed for being idle.
	ErrIdle = errors.New("ondari: connection closed after being idle")
	// ErrUnavailable reports that a reconnecting client has no channel because
	// opening failed. [Client.Send] returns it wrapped in [ErrNotSent], together with
	// the last error of Open, until the [Backoff] delay ends.
	ErrUnavailable = errors.New("ondari: not connected")
	// ErrNeedsOpener is returned by [NewClient] when given [WithReconnect],
	// since reconnecting needs an [Opener]; use [Connect] instead.
	ErrNeedsOpener = errors.New("ondari: reconnecting needs an opener, use Connect")
	errNilOpener   = errors.New("ondari: nil opener")
)

// Opener opens a new channel each time Open is called. Open must honor ctx,
// must return either a non-nil channel or an error, and should not retry or
// wait for the channel to become available: the caller decides when to call
// again. [Connect] calls it to open the first channel and, with
// [WithReconnect], to replace broken ones, one call at a time per client.
// [Single] turns an Opener into an [Acceptor] for [Serve].
// [*github.com/mniak/ondari/channel.Listener] and
// [*github.com/mniak/ondari/transport/tcp.Dialer] implement it.
type Opener interface {
	Open(ctx context.Context) (io.ReadWriteCloser, error)
}

// OpenerFunc is a function that implements [Opener].
type OpenerFunc func(ctx context.Context) (io.ReadWriteCloser, error)

// Open calls f(ctx).
func (f OpenerFunc) Open(ctx context.Context) (io.ReadWriteCloser, error) { return f(ctx) }

// Backoff decides how long a reconnecting client waits after failures
// consecutive failed calls to Open (starting at 1) before opening again. During that
// time requests fail at once with [ErrUnavailable]. See [WithReconnect].
type Backoff interface {
	Delay(failures int) time.Duration
}

// BackoffFunc is a function that implements [Backoff].
type BackoffFunc func(failures int) time.Duration

// Delay calls f(failures).
func (f BackoffFunc) Delay(failures int) time.Duration { return f(failures) }

// ConstantBackoff returns a [Backoff] that always waits d.
func ConstantBackoff(d time.Duration) Backoff {
	return BackoffFunc(func(int) time.Duration { return d })
}

// ExponentialBackoff returns a [Backoff] that waits base after the first
// failure and doubles the wait after each further failure, never exceeding
// limit. If base is greater than limit, it always waits limit.
func ExponentialBackoff(base, limit time.Duration) Backoff {
	return BackoffFunc(func(failures int) time.Duration {
		d := base
		for i := 1; i < failures && d < limit; i++ {
			d *= 2
		}
		return min(d, limit)
	})
}

type connection struct {
	requester mux.Requester
	watch     *idleWatch
	idle      bool
}

// Client sends requests over a channel and returns their responses,
// correlating them with the configured mux strategy. Create one with
// [NewClient] or [Connect]; the zero value is not usable.
//
// A Client is safe for concurrent use by multiple goroutines. Whether requests
// travel concurrently on the channel depends on the mux strategy: with
// [mux.Sequential] they queue in arrival order.
type Client struct {
	s       *clientSettings
	opener  Opener
	handler Handler
	opening chan struct{}

	mu       sync.Mutex
	current  *connection
	closed   bool
	failures int
	retryAt  time.Time
	lastErr  error
}

// NewClient returns a client that sends requests over channel, speaking
// protocol and configured by opts. The client lives as long as the channel: once the channel breaks, every
// request fails with [ErrNotSent] and [Client.Err] reports why.
//
// NewClient fails if channel is nil, if protocol lacks a framing or a
// mux, if the mux strategy refuses the channel, or with [ErrNeedsOpener] if
// [WithReconnect] was given. Except when channel is nil, the channel is closed
// when NewClient fails.
func NewClient(channel io.ReadWriteCloser, protocol Protocol, opts ...ClientOption) (*Client, error) {
	if channel == nil {
		return nil, errors.New("ondari: nil channel")
	}
	s := newClientSettings(protocol, opts)
	if err := s.validate(); err != nil {
		channel.Close()
		return nil, err
	}
	if s.reconnect {
		channel.Close()
		return nil, ErrNeedsOpener
	}
	return newClient(s, nil, channel)
}

// Connect opens a channel with opener and returns a client that sends requests
// over it, speaking protocol and configured by opts. It fails if opener is nil, if protocol lacks a
// framing or a mux, if the first Open fails or returns a nil channel,
// or if the mux strategy refuses the channel.
//
// Without [WithReconnect] the client behaves like one from [NewClient]. With
// it, a broken or idle channel is replaced by calling Open again on the next
// request.
func Connect(ctx context.Context, opener Opener, protocol Protocol, opts ...ClientOption) (*Client, error) {
	if opener == nil {
		return nil, errNilOpener
	}
	s := newClientSettings(protocol, opts)
	if err := s.validate(); err != nil {
		return nil, err
	}
	channel, err := opener.Open(ctx)
	if err != nil {
		return nil, err
	}
	if channel == nil {
		return nil, errors.New("ondari: opener returned a nil channel")
	}
	return newClient(s, opener, channel)
}

func (s *clientSettings) validate() error {
	return s.protocol.validate()
}

func newClient(s *clientSettings, opener Opener, channel io.ReadWriteCloser) (*Client, error) {
	c := &Client{s: s, opener: opener, opening: make(chan struct{}, 1)}
	conn, err := c.open(channel)
	if err != nil {
		return nil, err
	}
	c.current = conn
	c.handler = Chain(HandlerFunc(c.send), s.middleware...)
	return c, nil
}

func (c *Client) open(channel io.ReadWriteCloser) (*connection, error) {
	requester, err := c.s.protocol.mux.Requester(c.s.link(channel))
	if err != nil {
		channel.Close()
		return nil, err
	}
	conn := &connection{requester: requester}
	conn.watch = watchIdle(c.s.idle, requester, func() {
		c.mu.Lock()
		conn.idle = true
		c.mu.Unlock()
		c.s.log().Debug("closing idle connection", "after", c.s.idle)
	})
	return conn, nil
}

// Send sends request and waits for its response. If [WithRequestTimeout] was
// set, ctx is limited by that timeout, inside any middleware from
// [WithMiddleware], which runs around the call.
//
// Every error wraps either [ErrNotSent], when request was never written and can
// safely be sent again, or [ErrNoResponse], when it may have reached the peer,
// together with the original cause, such as [context.DeadlineExceeded],
// [ErrClosed], [ErrIdle] or [ErrUnavailable]. Errors added by middleware may
// not follow this rule.
//
// With [WithReconnect], a broken channel is replaced before sending, and a
// request that failed with [ErrNotSent] because the channel had broken is sent
// once more on a new channel. A request that may have been sent is never
// repeated.
//
// Send is safe for concurrent use, including concurrently with [Client.Close].
func (c *Client) Send(ctx context.Context, request []byte) ([]byte, error) {
	if c.s.requestTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.s.requestTimeout)
		defer cancel()
	}
	return c.handler.Handle(ctx, request)
}

func (c *Client) send(ctx context.Context, request []byte) ([]byte, error) {
	conn, err := c.acquire(ctx)
	if err != nil {
		return nil, err
	}
	response, err := conn.requester.Send(ctx, request)
	conn.watch.end()
	if err == nil || !c.s.reconnect || !errors.Is(err, ErrNotSent) || conn.requester.Err() == nil || ctx.Err() != nil {
		return response, err
	}
	conn, retryErr := c.acquire(ctx)
	if retryErr != nil {
		return nil, retryErr
	}
	response, err = conn.requester.Send(ctx, request)
	conn.watch.end()
	return response, err
}

func (c *Client) acquire(ctx context.Context) (*connection, error) {
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return nil, mux.NotSent(ErrClosed)
		}
		conn := c.current
		if conn.requester.Err() == nil && !conn.idle && conn.watch.begin() {
			c.mu.Unlock()
			return conn, nil
		}
		if !c.s.reconnect {
			err := c.brokenErr(conn)
			c.mu.Unlock()
			return nil, mux.NotSent(err)
		}
		if time.Now().Before(c.retryAt) {
			err := c.lastErr
			c.mu.Unlock()
			return nil, mux.NotSent(fmt.Errorf("%w: %w", ErrUnavailable, err))
		}
		c.mu.Unlock()

		if err := c.reopen(ctx, conn); err != nil {
			return nil, err
		}
	}
}

func (c *Client) brokenErr(conn *connection) error {
	if conn.idle {
		return ErrIdle
	}
	if err := conn.requester.Err(); err != nil {
		return err
	}
	return ErrClosed
}

func (c *Client) reopen(ctx context.Context, stale *connection) error {
	select {
	case c.opening <- struct{}{}:
	case <-ctx.Done():
		return mux.NotSent(ctx.Err())
	}
	defer func() { <-c.opening }()

	c.mu.Lock()
	replaced := c.current != stale || c.closed
	c.mu.Unlock()
	if replaced {
		return nil
	}

	stale.watch.stop()
	_ = stale.requester.Close()
	conn, err := c.connect(ctx)

	c.mu.Lock()
	defer c.mu.Unlock()
	log := c.s.log()
	if err != nil {
		if ctx.Err() == nil {
			c.failures++
			c.lastErr = err
			if c.s.backoff != nil {
				c.retryAt = time.Now().Add(c.s.backoff.Delay(c.failures))
			}
		}
		log.Warn("reconnect failed", "error", err, "failures", c.failures)
		return mux.NotSent(fmt.Errorf("%w: %w", ErrUnavailable, err))
	}
	if c.closed {
		conn.watch.stop()
		_ = conn.requester.Close()
		return nil
	}
	if c.failures > 0 || !stale.idle {
		log.Info("reconnected", "failures", c.failures)
	}
	c.failures, c.retryAt, c.lastErr = 0, time.Time{}, nil
	c.current = conn
	return nil
}

func (c *Client) connect(ctx context.Context) (*connection, error) {
	channel, err := c.opener.Open(ctx)
	if err != nil {
		return nil, err
	}
	if channel == nil {
		return nil, errors.New("ondari: opener returned a nil channel")
	}
	return c.open(channel)
}

// Err returns nil while the client can still send requests. It returns
// [ErrClosed] after [Client.Close]; [ErrIdle] if the channel was closed by
// [WithIdleTimeout]; or the error that broke the channel. A client with
// [WithReconnect] always returns nil until closed, since it replaces broken
// channels. Err is safe for concurrent use.
func (c *Client) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrClosed
	}
	if c.s.reconnect {
		return nil
	}
	conn := c.current
	if conn.idle || conn.requester.Err() != nil {
		return c.brokenErr(conn)
	}
	return nil
}

// Close closes the client and its current channel. Requests in flight fail,
// and later requests fail with [ErrClosed] wrapped in [ErrNotSent]. Calling
// Close more than once returns nil. Close is safe for concurrent use.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	conn := c.current
	c.mu.Unlock()
	conn.watch.stop()
	return conn.requester.Close()
}
