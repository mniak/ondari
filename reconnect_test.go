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
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var tagged = ondari.NewProtocol(framing.LengthPrefix(framing.Uint16BE), mux.TagPrefix(4))

type dialer struct {
	ln     *channel.Listener
	fail   atomic.Bool
	dials  atomic.Int32
	mu     sync.Mutex
	conns  []io.Closer
	closed chan struct{}
}

func newDialer(t *testing.T, handler ondari.Handler, protocol ondari.Protocol, opts ...ondari.ServeOption) *dialer {
	t.Helper()
	d := &dialer{ln: channel.Listen(), closed: make(chan struct{}, 100)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = ondari.Serve(ctx, d.ln, handler, protocol, opts...)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return d
}

func (d *dialer) Open(ctx context.Context) (io.ReadWriteCloser, error) {
	d.dials.Add(1)
	if d.fail.Load() {
		return nil, errors.New("unreachable")
	}
	conn, err := d.ln.Dial(ctx)
	if err != nil {
		return nil, err
	}
	traced := channel.Trace(conn, channel.TracerFunc(func(e channel.Event) {
		if e.Direction == channel.Closed {
			d.closed <- struct{}{}
		}
	}))
	d.mu.Lock()
	d.conns = append(d.conns, conn)
	d.mu.Unlock()
	return traced, nil
}

func (d *dialer) drop(t *testing.T) {
	t.Helper()
	d.mu.Lock()
	last := d.conns[len(d.conns)-1]
	d.mu.Unlock()
	last.Close()
	select {
	case <-d.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("the client did not notice the drop")
	}
}

func TestReconnectNeedsADialer(t *testing.T) {
	a, b := channel.Pipe()
	defer b.Close()

	_, err := ondari.NewClient(a, raw, ondari.WithReconnect(nil))

	assert.ErrorIs(t, err, ondari.ErrNeedsOpener)
	_, err = a.Write([]byte("x"))
	assert.Error(t, err)
}

func TestDialFailures(t *testing.T) {
	_, err := ondari.Connect(context.Background(), nil, raw)
	assert.Error(t, err)

	_, err = ondari.Connect(context.Background(), ondari.OpenerFunc(func(context.Context) (io.ReadWriteCloser, error) {
		return nil, errors.New("unreachable")
	}), raw, ondari.WithReconnect(nil))
	assert.EqualError(t, err, "unreachable")

	_, err = ondari.Connect(context.Background(), ondari.OpenerFunc(func(context.Context) (io.ReadWriteCloser, error) { return nil, nil }), raw)
	assert.Error(t, err)

	_, err = ondari.Connect(context.Background(), ondari.OpenerFunc(func(context.Context) (io.ReadWriteCloser, error) {
		a, _ := channel.Pipe()
		return a, nil
	}), ondari.NewProtocol(framing.Raw(0), nil))
	assert.Error(t, err)
}

func TestDialWithoutReconnectStaysBroken(t *testing.T) {
	d := newDialer(t, upperCaseHandler, tagged)
	c, err := ondari.Connect(context.Background(), d, tagged)
	require.NoError(t, err)
	defer c.Close()

	d.drop(t)
	_, err = c.Send(context.Background(), []byte("x"))

	assert.ErrorIs(t, err, ondari.ErrNotSent)
	assert.ErrorIs(t, err, mux.ErrBroken)
	assert.ErrorIs(t, c.Err(), mux.ErrBroken)
	assert.Equal(t, int32(1), d.dials.Load())
}

func TestReconnectAfterADrop(t *testing.T) {
	d := newDialer(t, upperCaseHandler, tagged)
	c, err := ondari.Connect(context.Background(), d, tagged, ondari.WithReconnect(nil))
	require.NoError(t, err)
	defer c.Close()

	for range 3 {
		d.drop(t)
		got, err := c.Send(context.Background(), []byte("x"))
		require.NoError(t, err)
		assert.Equal(t, "X", string(got))
		assert.NoError(t, c.Err())
	}
	assert.Equal(t, int32(4), d.dials.Load())
}

func TestReconnectDialsOnceForManyRequests(t *testing.T) {
	d := newDialer(t, upperCaseHandler, tagged)
	c, err := ondari.Connect(context.Background(), d, tagged, ondari.WithReconnect(nil))
	require.NoError(t, err)
	defer c.Close()
	d.drop(t)

	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := c.Send(context.Background(), []byte("x"))
			assert.NoError(t, err)
			assert.Equal(t, "X", string(got))
		}()
	}
	wg.Wait()

	assert.Equal(t, int32(2), d.dials.Load())
}

func TestReconnectNeverRepeatsARequestThatMayHaveBeenSent(t *testing.T) {
	var received atomic.Int32
	var dials atomic.Int32
	dial := func(context.Context) (io.ReadWriteCloser, error) {
		dials.Add(1)
		client, server := channel.Pipe()
		go func() {
			framer := framing.LengthPrefix(framing.Uint16BE).NewFramer(server)
			if _, err := framer.ReadFrame(); err == nil {
				received.Add(1)
			}
			server.Close()
		}()
		return client, nil
	}
	c, err := ondari.Connect(context.Background(), ondari.OpenerFunc(dial), tagged, ondari.WithReconnect(nil))
	require.NoError(t, err)
	defer c.Close()

	_, err = c.Send(context.Background(), []byte("debit"))

	assert.ErrorIs(t, err, ondari.ErrNoResponse)
	assert.Equal(t, int32(1), received.Load())
	assert.Equal(t, int32(1), dials.Load())
}

func TestReconnectWithSequentialMux(t *testing.T) {
	protocol := ondari.NewProtocol(framing.LengthPrefix(framing.Uint16BE), mux.Sequential())
	d := newDialer(t, upperCaseHandler, protocol)
	c, err := ondari.Connect(context.Background(), d, protocol, ondari.WithReconnect(nil))
	require.NoError(t, err)
	defer c.Close()

	d.mu.Lock()
	d.conns[0].Close()
	d.mu.Unlock()
	_, err = c.Send(context.Background(), []byte("x"))
	if err != nil {
		assert.ErrorIs(t, err, ondari.ErrNoResponse)
	}
	got, err := c.Send(context.Background(), []byte("y"))

	require.NoError(t, err)
	assert.Equal(t, "Y", string(got))
}

func TestReconnectBackoff(t *testing.T) {
	d := newDialer(t, upperCaseHandler, tagged)
	c, err := ondari.Connect(context.Background(), d, tagged, ondari.WithReconnect(ondari.ConstantBackoff(150*time.Millisecond)))
	require.NoError(t, err)
	defer c.Close()

	d.fail.Store(true)
	d.drop(t)
	_, err = c.Send(context.Background(), []byte("x"))
	assert.ErrorIs(t, err, ondari.ErrNotSent)
	assert.ErrorIs(t, err, ondari.ErrUnavailable)
	assert.ErrorContains(t, err, "unreachable")
	assert.Equal(t, int32(2), d.dials.Load())

	_, err = c.Send(context.Background(), []byte("x"))
	assert.ErrorIs(t, err, ondari.ErrUnavailable)
	assert.Equal(t, int32(2), d.dials.Load())

	d.fail.Store(false)
	assert.Eventually(t, func() bool {
		got, err := c.Send(context.Background(), []byte("x"))
		return err == nil && string(got) == "X"
	}, 2*time.Second, 20*time.Millisecond)
	assert.Equal(t, int32(3), d.dials.Load())
}

func TestReconnectWithoutBackoffRetriesEveryRequest(t *testing.T) {
	d := newDialer(t, upperCaseHandler, tagged)
	c, err := ondari.Connect(context.Background(), d, tagged, ondari.WithReconnect(nil))
	require.NoError(t, err)
	defer c.Close()

	d.fail.Store(true)
	d.drop(t)
	for range 3 {
		_, err = c.Send(context.Background(), []byte("x"))
		assert.ErrorIs(t, err, ondari.ErrUnavailable)
	}
	assert.Equal(t, int32(4), d.dials.Load())
}

func TestReconnectingClientClose(t *testing.T) {
	d := newDialer(t, upperCaseHandler, tagged)
	c, err := ondari.Connect(context.Background(), d, tagged, ondari.WithReconnect(nil))
	require.NoError(t, err)

	require.NoError(t, c.Close())
	require.NoError(t, c.Close())
	_, err = c.Send(context.Background(), []byte("x"))

	assert.ErrorIs(t, err, ondari.ErrNotSent)
	assert.ErrorIs(t, err, ondari.ErrClosed)
	assert.ErrorIs(t, c.Err(), ondari.ErrClosed)
	assert.Equal(t, int32(1), d.dials.Load())
}

func TestReconnectHonoursTheContextWhileDialing(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	var first atomic.Bool
	dial := func(ctx context.Context) (io.ReadWriteCloser, error) {
		if first.CompareAndSwap(false, true) {
			a, b := channel.Pipe()
			b.Close()
			return a, nil
		}
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil, ctx.Err()
	}
	c, err := ondari.Connect(context.Background(), ondari.OpenerFunc(dial), tagged, ondari.WithReconnect(ondari.ConstantBackoff(time.Hour)))
	require.NoError(t, err)
	defer c.Close()

	attempt := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, err := c.Send(ctx, []byte("x"))
		return err
	}
	require.Eventually(t, func() bool {
		err := attempt()
		return errors.Is(err, ondari.ErrNotSent) && errors.Is(err, context.DeadlineExceeded)
	}, 2*time.Second, 10*time.Millisecond)

	err = attempt()
	assert.ErrorIs(t, err, ondari.ErrNotSent)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestBackoffs(t *testing.T) {
	assert.Equal(t, time.Second, ondari.ConstantBackoff(time.Second).Delay(7))

	exp := ondari.ExponentialBackoff(100*time.Millisecond, time.Second)
	assert.Equal(t, 100*time.Millisecond, exp.Delay(1))
	assert.Equal(t, 200*time.Millisecond, exp.Delay(2))
	assert.Equal(t, 400*time.Millisecond, exp.Delay(3))
	assert.Equal(t, 800*time.Millisecond, exp.Delay(4))
	assert.Equal(t, time.Second, exp.Delay(5))
	assert.Equal(t, time.Second, exp.Delay(1000))
}
