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
	ErrNotSent      = mux.ErrNotSent
	ErrNoResponse   = mux.ErrNoResponse
	ErrClosed       = mux.ErrClosed
	ErrIdle         = errors.New("ondari: connection closed after being idle")
	ErrUnavailable  = errors.New("ondari: not connected")
	ErrNeedsDialer  = errors.New("ondari: reconnecting needs a dialer, use Dial")
	errNilDialer    = errors.New("ondari: nil dialer")
	errInvalidSetup = errors.New("ondari: framing and mux must not be nil")
)

type Dialer func(ctx context.Context) (io.ReadWriteCloser, error)

type Backoff func(failures int) time.Duration

func ConstantBackoff(d time.Duration) Backoff {
	return func(int) time.Duration { return d }
}

func ExponentialBackoff(base, limit time.Duration) Backoff {
	return func(failures int) time.Duration {
		d := base
		for i := 1; i < failures && d < limit; i++ {
			d *= 2
		}
		return min(d, limit)
	}
}

type connection struct {
	requester mux.Requester
	watch     *idleWatch
	idle      bool
}

type Client struct {
	s       *clientSettings
	dial    Dialer
	handler Handler
	dialing chan struct{}

	mu       sync.Mutex
	current  *connection
	closed   bool
	failures int
	retryAt  time.Time
	lastErr  error
}

func NewClient(channel io.ReadWriteCloser, opts ...ClientOption) (*Client, error) {
	if channel == nil {
		return nil, errors.New("ondari: nil channel")
	}
	s := newClientSettings(opts)
	if err := s.validate(); err != nil {
		channel.Close()
		return nil, err
	}
	if s.reconnect {
		channel.Close()
		return nil, ErrNeedsDialer
	}
	return newClient(s, nil, channel)
}

func Dial(ctx context.Context, dial Dialer, opts ...ClientOption) (*Client, error) {
	if dial == nil {
		return nil, errNilDialer
	}
	s := newClientSettings(opts)
	if err := s.validate(); err != nil {
		return nil, err
	}
	channel, err := dial(ctx)
	if err != nil {
		return nil, err
	}
	if channel == nil {
		return nil, errors.New("ondari: dialer returned a nil channel")
	}
	return newClient(s, dial, channel)
}

func (s *clientSettings) validate() error {
	if s.framing == nil || s.mux == nil {
		return errInvalidSetup
	}
	return nil
}

func newClient(s *clientSettings, dial Dialer, channel io.ReadWriteCloser) (*Client, error) {
	c := &Client{s: s, dial: dial, dialing: make(chan struct{}, 1)}
	conn, err := c.open(channel)
	if err != nil {
		return nil, err
	}
	c.current = conn
	c.handler = Chain(c.do, s.middleware...)
	return c, nil
}

func (c *Client) open(channel io.ReadWriteCloser) (*connection, error) {
	requester, err := c.s.mux.Requester(c.s.link(channel))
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

func (c *Client) Do(ctx context.Context, request []byte) ([]byte, error) {
	if c.s.requestTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.s.requestTimeout)
		defer cancel()
	}
	return c.handler(ctx, request)
}

func (c *Client) do(ctx context.Context, request []byte) ([]byte, error) {
	conn, err := c.acquire(ctx)
	if err != nil {
		return nil, err
	}
	response, err := conn.requester.Do(ctx, request)
	conn.watch.end()
	if err == nil || !c.s.reconnect || !errors.Is(err, ErrNotSent) || conn.requester.Err() == nil || ctx.Err() != nil {
		return response, err
	}
	conn, retryErr := c.acquire(ctx)
	if retryErr != nil {
		return nil, retryErr
	}
	response, err = conn.requester.Do(ctx, request)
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

		if err := c.redial(ctx, conn); err != nil {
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

func (c *Client) redial(ctx context.Context, stale *connection) error {
	select {
	case c.dialing <- struct{}{}:
	case <-ctx.Done():
		return mux.NotSent(ctx.Err())
	}
	defer func() { <-c.dialing }()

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
				c.retryAt = time.Now().Add(c.s.backoff(c.failures))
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
	channel, err := c.dial(ctx)
	if err != nil {
		return nil, err
	}
	if channel == nil {
		return nil, errors.New("ondari: dialer returned a nil channel")
	}
	return c.open(channel)
}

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
