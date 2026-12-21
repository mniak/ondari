package channel

import (
	"context"
	"errors"
	"io"
	"sync"
)

// ErrListenerClosed is returned by [Listener.Accept] and [Listener.Dial]
// once the listener has been closed.
var ErrListenerClosed = errors.New("channel: listener closed")

// Listener is an in-memory listener. Each successful [Listener.Dial]
// creates a [Pipe] and hands one end to a pending [Listener.Accept] and the
// other to the caller, so no network is involved.
//
// A Listener satisfies the acceptor expected by ondari.Serve, and its Open
// method fits ondari.Opener. It is safe for concurrent use: any number of
// goroutines may call Accept, Dial and Close at the same time.
//
// Create a Listener with [Listen]; the zero value is not usable.
type Listener struct {
	incoming chan io.ReadWriteCloser
	done     chan struct{}
	once     sync.Once
}

// Listen returns a new, open in-memory [Listener].
func Listen() *Listener {
	return &Listener{incoming: make(chan io.ReadWriteCloser), done: make(chan struct{})}
}

// Accept waits for the next [Listener.Dial] and returns the server end of
// its pipe, which is an [*End]. It blocks until a connection arrives or the
// listener is closed, in which case it returns [ErrListenerClosed]; closing
// the listener unblocks a pending Accept.
func (l *Listener) Accept() (io.ReadWriteCloser, error) {
	select {
	case c := <-l.incoming:
		return c, nil
	case <-l.done:
		return nil, ErrListenerClosed
	}
}

// Dial connects to the listener and returns the client end of a new pipe,
// which is an [*End]. The connection is handed over synchronously: Dial
// blocks until a call to [Listener.Accept] takes the other end. It returns
// [ErrListenerClosed] if the listener is or becomes closed, and ctx.Err()
// if ctx ends first; in both cases no connection is made.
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

// Close closes the listener. Pending and later calls to [Listener.Accept]
// and [Listener.Dial] fail with [ErrListenerClosed]. Connections already
// accepted are not affected. Close is idempotent and always returns nil.
func (l *Listener) Close() error {
	l.once.Do(func() { close(l.done) })
	return nil
}

// Open calls [Listener.Dial]. With it, a Listener implements ondari.Opener,
// so l can be passed to ondari.Connect directly.
func (l *Listener) Open(ctx context.Context) (io.ReadWriteCloser, error) {
	return l.Dial(ctx)
}
