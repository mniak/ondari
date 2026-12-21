package ondari

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"
)

// Acceptor hands over channels to [Serve], one per call to Accept, as they
// arrive. Close must unblock a pending Accept. An Accept error with a Temporary method that returns true is retried
// after a growing delay; any other error ends [Serve].
// [*github.com/mniak/ondari/channel.Listener] and tcp.Listener implement it,
// and [Single] turns an [Opener] into one.
type Acceptor interface {
	Accept() (io.ReadWriteCloser, error)
	Close() error
}

// Serve accepts channels from acceptor and serves each one in its own
// goroutine with handler, as [ServeConn] would, until ctx ends or Accept fails
// with an error that is not temporary.
//
// The acceptor sets the pace: Serve calls Accept again as soon as a channel is
// handed over, so a listener serves many channels at once, while [Single]
// serves one at a time. [WithMaxChannels] limits how many are open.
//
// Serve always closes acceptor before returning, and closes every channel it
// accepted. It waits for the goroutines serving them to finish, so handlers
// should return when their context ends. When ctx ends, Serve returns the
// error of ctx; otherwise it returns the error from Accept.
//
// It fails at once if acceptor or handler is nil, if [WithFraming] or
// [WithMux] were given nil, or if the mux strategy refuses to serve. Errors of
// single channels are logged and do not end Serve.
func Serve(ctx context.Context, acceptor Acceptor, handler Handler, opts ...ServeOption) error {
	if acceptor == nil {
		return errors.New("ondari: nil acceptor")
	}
	defer acceptor.Close()
	s := newServeSettings(opts)
	if handler == nil {
		return errors.New("ondari: nil handler")
	}
	if s.framing == nil || s.mux == nil {
		return errors.New("ondari: framing and mux must not be nil")
	}
	if _, err := s.mux.Responder(s.link(nopChannel{})); err != nil {
		return err
	}
	srv := &server{settings: s, handler: s.wrap(handler), channels: make(map[io.Closer]struct{})}
	return srv.run(ctx, acceptor)
}

type server struct {
	settings *serveSettings
	handler  Handler

	mu       sync.Mutex
	channels map[io.Closer]struct{}
	closed   bool
}

func (srv *server) run(parent context.Context, acceptor Acceptor) error {
	ctx, cancel := context.WithCancel(parent)
	var wg sync.WaitGroup
	stop := context.AfterFunc(ctx, func() { srv.shutdown(acceptor) })
	defer func() {
		cancel()
		stop()
		srv.shutdown(acceptor)
		wg.Wait()
	}()

	var slots chan struct{}
	if n := srv.settings.maxChannels; n > 0 {
		slots = make(chan struct{}, n)
	}
	log := srv.settings.log()
	var delay time.Duration
	for {
		if slots != nil {
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return parent.Err()
			}
		}
		release := func() {
			if slots != nil {
				<-slots
			}
		}
		channel, err := acceptor.Accept()
		if err != nil {
			release()
		}
		if err != nil {
			if ctx.Err() != nil {
				return parent.Err()
			}
			if !temporary(err) {
				return err
			}
			delay = nextDelay(delay)
			log.Warn("accept failed, retrying", "error", err, "delay", delay)
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
				continue
			case <-ctx.Done():
				timer.Stop()
				return parent.Err()
			}
		}
		delay = 0

		if !srv.track(channel) {
			release()
			channel.Close()
			return parent.Err()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer release()
			defer srv.untrack(channel)
			if err := srv.serveChannel(ctx, channel); err != nil && !errors.Is(err, context.Canceled) {
				log.Debug("channel ended", "error", err)
			}
		}()
	}
}

func (srv *server) serveChannel(ctx context.Context, channel io.ReadWriteCloser) error {
	responder, err := srv.settings.mux.Responder(srv.settings.link(channel))
	if err != nil {
		channel.Close()
		return err
	}
	return srv.settings.serve(ctx, responder, channel, srv.handler)
}

func (srv *server) shutdown(acceptor Acceptor) {
	_ = acceptor.Close()
	srv.mu.Lock()
	srv.closed = true
	open := make([]io.Closer, 0, len(srv.channels))
	for channel := range srv.channels {
		open = append(open, channel)
	}
	srv.mu.Unlock()
	for _, channel := range open {
		_ = channel.Close()
	}
}

func (srv *server) track(channel io.Closer) bool {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	if srv.closed {
		return false
	}
	srv.channels[channel] = struct{}{}
	return true
}

func (srv *server) untrack(channel io.Closer) {
	srv.mu.Lock()
	delete(srv.channels, channel)
	srv.mu.Unlock()
	_ = channel.Close()
}

func temporary(err error) bool {
	var t interface{ Temporary() bool }
	return errors.As(err, &t) && t.Temporary()
}

func nextDelay(d time.Duration) time.Duration {
	if d == 0 {
		return 5 * time.Millisecond
	}
	return min(d*2, time.Second)
}

type nopChannel struct{}

func (nopChannel) Read([]byte) (int, error)    { return 0, io.EOF }
func (nopChannel) Write(p []byte) (int, error) { return len(p), nil }
func (nopChannel) Close() error                { return nil }
