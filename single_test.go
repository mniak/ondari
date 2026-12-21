package ondari_test

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/channel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type device struct {
	mu      sync.Mutex
	present bool
	open    int
	maxOpen int
	opens   atomic.Int32
	peers   chan *channel.End
}

func newDevice() *device {
	return &device{present: true, peers: make(chan *channel.End, 10)}
}

func (d *device) Open(context.Context) (io.ReadWriteCloser, error) {
	d.opens.Add(1)
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.present {
		return nil, errors.New("no such device")
	}
	if d.open > 0 {
		return nil, errors.New("device busy")
	}
	d.open++
	d.maxOpen = max(d.maxOpen, d.open)
	local, peer := channel.Pipe()
	d.peers <- peer
	var once sync.Once
	return closeHook{local, func() {
		once.Do(func() {
			d.mu.Lock()
			d.open--
			d.mu.Unlock()
		})
	}}, nil
}

func (d *device) setPresent(present bool) {
	d.mu.Lock()
	d.present = present
	d.mu.Unlock()
}

type closeHook struct {
	*channel.End
	onClose func()
}

func (c closeHook) Close() error {
	err := c.End.Close()
	if err == nil {
		c.onClose()
	}
	return err
}

func serveSingle(t *testing.T, d *device, opts ...ondari.ServeOption) <-chan error {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ondari.Serve(ctx, ondari.Single(d), upperCaseHandler, raw, opts...) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("Serve did not stop")
		}
	})
	return done
}

func nextPeer(t *testing.T, d *device) *ondari.Client {
	t.Helper()
	select {
	case peer := <-d.peers:
		c, err := ondari.NewClient(peer, raw)
		require.NoError(t, err)
		t.Cleanup(func() { c.Close() })
		return c
	case <-time.After(5 * time.Second):
		t.Fatal("the device was not opened")
		return nil
	}
}

func TestSingleServesOneChannelAtATime(t *testing.T) {
	d := newDevice()
	serveSingle(t, d)

	first := nextPeer(t, d)
	got, err := first.Send(context.Background(), []byte("a"))
	require.NoError(t, err)
	assert.Equal(t, "A", string(got))

	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(1), d.opens.Load())

	require.NoError(t, first.Close())
	second := nextPeer(t, d)
	got, err = second.Send(context.Background(), []byte("b"))
	require.NoError(t, err)
	assert.Equal(t, "B", string(got))

	d.mu.Lock()
	defer d.mu.Unlock()
	assert.Equal(t, 1, d.maxOpen)
}

func TestSingleRetriesUntilTheDeviceComesBack(t *testing.T) {
	d := newDevice()
	d.setPresent(false)
	serveSingle(t, d)

	assert.Eventually(t, func() bool { return d.opens.Load() >= 3 }, 5*time.Second, 5*time.Millisecond)
	d.setPresent(true)

	c := nextPeer(t, d)
	got, err := c.Send(context.Background(), []byte("x"))
	require.NoError(t, err)
	assert.Equal(t, "X", string(got))
}

func TestSingleReopensAfterIdleTimeout(t *testing.T) {
	d := newDevice()
	serveSingle(t, d, ondari.WithIdleTimeout(idle))

	nextPeer(t, d)
	c := nextPeer(t, d)
	assert.GreaterOrEqual(t, d.opens.Load(), int32(2))
	got, err := c.Send(context.Background(), []byte("x"))
	require.NoError(t, err)
	assert.Equal(t, "X", string(got))
}

func TestSingleClose(t *testing.T) {
	blocked := ondari.OpenerFunc(func(ctx context.Context) (io.ReadWriteCloser, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	acceptor := ondari.Single(blocked)
	done := make(chan error, 1)
	go func() {
		_, err := acceptor.Accept()
		done <- err
	}()
	time.Sleep(20 * time.Millisecond)

	require.NoError(t, acceptor.Close())

	select {
	case err := <-done:
		assert.ErrorIs(t, err, ondari.ErrAcceptorClosed)
	case <-time.After(2 * time.Second):
		t.Fatal("Accept did not return")
	}
	_, err := acceptor.Accept()
	assert.ErrorIs(t, err, ondari.ErrAcceptorClosed)
}

func TestSingleErrors(t *testing.T) {
	_, err := ondari.Single(nil).Accept()
	assert.Error(t, err)

	cause := errors.New("busy")
	_, err = ondari.Single(ondari.OpenerFunc(func(context.Context) (io.ReadWriteCloser, error) {
		return nil, cause
	})).Accept()
	assert.ErrorIs(t, err, cause)
	var temp interface{ Temporary() bool }
	require.ErrorAs(t, err, &temp)
	assert.True(t, temp.Temporary())

	_, err = ondari.Single(ondari.OpenerFunc(func(context.Context) (io.ReadWriteCloser, error) {
		return nil, nil
	})).Accept()
	assert.Error(t, err)
}

func TestServeStopsWithSingle(t *testing.T) {
	d := newDevice()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ondari.Serve(ctx, ondari.Single(d), upperCaseHandler, raw) }()
	nextPeer(t, d)

	cancel()

	select {
	case err := <-done:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not stop")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	assert.Equal(t, 0, d.open)
}

func TestWithMaxChannels(t *testing.T) {
	ln := channel.Listen()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = ondari.Serve(ctx, ln, upperCaseHandler, raw, ondari.WithMaxChannels(1))
	}()
	defer func() {
		cancel()
		<-done
	}()

	first, err := ondari.Connect(ctx, ln, raw)
	require.NoError(t, err)

	dialCtx, dialCancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer dialCancel()
	_, err = ln.Dial(dialCtx)
	assert.ErrorIs(t, err, context.DeadlineExceeded, "a second channel must wait")

	require.NoError(t, first.Close())
	second, err := ondari.Connect(ctx, ln, raw)
	require.NoError(t, err)
	defer second.Close()
	got, err := second.Send(ctx, []byte("x"))
	require.NoError(t, err)
	assert.Equal(t, "X", string(got))
}

var _ ondari.Opener = (*device)(nil)
