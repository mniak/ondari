package ondari

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

// ErrAcceptorClosed is returned by Accept once the acceptor from [Single] is
// closed.
var ErrAcceptorClosed = errors.New("ondari: acceptor closed")

// Single returns an [Acceptor] that opens channels with opener, one at a
// time, for [Serve]. It suits channels that cannot be open twice, such as a
// serial port, or a connection this side opens while the peer sends the
// requests.
//
// Accept waits until the channel it handed over last is closed, then calls
// Open once. When Open fails, Accept returns the error marked as temporary, so
// Serve waits and calls Accept again: a device that is unplugged or busy is
// tried again until it comes back, and the opener itself never waits or
// retries. Close makes a pending or later Accept return [ErrAcceptorClosed]
// and cancels a running Open; it does not close the channel handed over,
// which belongs to Serve. Single is safe for concurrent use.
func Single(opener Opener) Acceptor {
	ctx, cancel := context.WithCancel(context.Background())
	return &single{opener: opener, ctx: ctx, cancel: cancel}
}

type single struct {
	opener Opener
	ctx    context.Context
	cancel context.CancelFunc

	mu      sync.Mutex
	current chan struct{}
}

func (s *single) Accept() (io.ReadWriteCloser, error) {
	if s.opener == nil {
		return nil, errNilOpener
	}
	s.mu.Lock()
	current := s.current
	s.mu.Unlock()
	if current != nil {
		select {
		case <-current:
		case <-s.ctx.Done():
			return nil, ErrAcceptorClosed
		}
	}
	if s.ctx.Err() != nil {
		return nil, ErrAcceptorClosed
	}
	channel, err := s.opener.Open(s.ctx)
	if s.ctx.Err() != nil {
		if channel != nil {
			channel.Close()
		}
		return nil, ErrAcceptorClosed
	}
	if err != nil {
		return nil, temporaryError{err}
	}
	if channel == nil {
		return nil, temporaryError{errors.New("ondari: opener returned a nil channel")}
	}
	closed := make(chan struct{})
	s.mu.Lock()
	s.current = closed
	s.mu.Unlock()
	return &singleChannel{ReadWriteCloser: channel, closed: closed}, nil
}

func (s *single) Close() error {
	s.cancel()
	return nil
}

type singleChannel struct {
	io.ReadWriteCloser
	once   sync.Once
	closed chan struct{}
}

func (c *singleChannel) Close() error {
	err := c.ReadWriteCloser.Close()
	c.once.Do(func() { close(c.closed) })
	return err
}

func (c *singleChannel) SetDeadline(t time.Time) error {
	if d, ok := c.ReadWriteCloser.(interface{ SetDeadline(time.Time) error }); ok {
		return d.SetDeadline(t)
	}
	return os.ErrNoDeadline
}

func (c *singleChannel) SetReadDeadline(t time.Time) error {
	if d, ok := c.ReadWriteCloser.(interface{ SetReadDeadline(time.Time) error }); ok {
		return d.SetReadDeadline(t)
	}
	return os.ErrNoDeadline
}

func (c *singleChannel) SetWriteDeadline(t time.Time) error {
	if d, ok := c.ReadWriteCloser.(interface{ SetWriteDeadline(time.Time) error }); ok {
		return d.SetWriteDeadline(t)
	}
	return os.ErrNoDeadline
}

type temporaryError struct{ err error }

func (e temporaryError) Error() string   { return fmt.Sprintf("ondari: open failed: %v", e.err) }
func (e temporaryError) Unwrap() error   { return e.err }
func (e temporaryError) Temporary() bool { return true }
