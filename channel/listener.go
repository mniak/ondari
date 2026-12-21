package channel

import (
	"context"
	"errors"
	"io"
	"sync"
)

var ErrListenerClosed = errors.New("channel: listener closed")

type Listener struct {
	incoming chan io.ReadWriteCloser
	done     chan struct{}
	once     sync.Once
}

func Listen() *Listener {
	return &Listener{incoming: make(chan io.ReadWriteCloser), done: make(chan struct{})}
}

func (l *Listener) Accept() (io.ReadWriteCloser, error) {
	select {
	case c := <-l.incoming:
		return c, nil
	case <-l.done:
		return nil, ErrListenerClosed
	}
}

func (l *Listener) Dial(ctx context.Context) (io.ReadWriteCloser, error) {
	client, server := Pipe()
	select {
	case l.incoming <- server:
		return client, nil
	case <-l.done:
		return nil, ErrListenerClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (l *Listener) Close() error {
	l.once.Do(func() { close(l.done) })
	return nil
}
