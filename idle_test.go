package ondari_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/channel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const idle = 80 * time.Millisecond

func TestClientIdleTimeoutClosesTheConnection(t *testing.T) {
	d := newDialer(t, upperCaseHandler, tagged)
	c, err := ondari.Connect(context.Background(), d, tagged, ondari.WithIdleTimeout(idle))
	require.NoError(t, err)
	defer c.Close()

	_, err = c.Send(context.Background(), []byte("x"))
	require.NoError(t, err)
	select {
	case <-d.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("the idle connection was not closed")
	}

	_, err = c.Send(context.Background(), []byte("x"))
	assert.ErrorIs(t, err, ondari.ErrNotSent)
	assert.ErrorIs(t, err, ondari.ErrIdle)
	assert.ErrorIs(t, c.Err(), ondari.ErrIdle)
}

func TestClientIdleTimeoutStartsWithTheConnection(t *testing.T) {
	a, b := channel.Pipe()
	serve(t, b, upperCaseHandler)
	c, err := ondari.NewClient(a, ondari.WithIdleTimeout(idle))
	require.NoError(t, err)
	defer c.Close()

	assert.Eventually(t, func() bool { return c.Err() != nil }, 2*time.Second, 10*time.Millisecond)
	assert.ErrorIs(t, c.Err(), ondari.ErrIdle)
}

func TestClientActivityKeepsTheConnection(t *testing.T) {
	d := newDialer(t, upperCaseHandler, tagged)
	c, err := ondari.Connect(context.Background(), d, tagged, ondari.WithIdleTimeout(idle))
	require.NoError(t, err)
	defer c.Close()

	deadline := time.Now().Add(4 * idle)
	for time.Now().Before(deadline) {
		_, err := c.Send(context.Background(), []byte("x"))
		require.NoError(t, err)
		time.Sleep(idle / 4)
	}
	assert.NoError(t, c.Err())
}

func TestClientIdleTimeoutSparesLongRequests(t *testing.T) {
	slow := func(_ context.Context, r []byte) ([]byte, error) {
		time.Sleep(3 * idle)
		return r, nil
	}
	d := newDialer(t, ondari.HandlerFunc(slow), tagged)
	c, err := ondari.Connect(context.Background(), d, tagged, ondari.WithIdleTimeout(idle))
	require.NoError(t, err)
	defer c.Close()

	got, err := c.Send(context.Background(), []byte("x"))

	require.NoError(t, err)
	assert.Equal(t, "x", string(got))
}

func TestClientIdleTimeoutWithReconnect(t *testing.T) {
	d := newDialer(t, upperCaseHandler, tagged)
	c, err := ondari.Connect(context.Background(), d, tagged,
		ondari.WithIdleTimeout(idle),
		ondari.WithReconnect(ondari.ConstantBackoff(time.Hour)),
	)
	require.NoError(t, err)
	defer c.Close()

	for i := range 3 {
		select {
		case <-d.closed:
		case <-time.After(2 * time.Second):
			t.Fatalf("connection %d was not closed", i)
		}
		got, err := c.Send(context.Background(), []byte("x"))
		require.NoError(t, err)
		assert.Equal(t, "X", string(got))
	}
	assert.Equal(t, int32(4), d.dials.Load())
	assert.NoError(t, c.Err())
}

func TestClientWithoutIdleTimeoutKeepsTheConnection(t *testing.T) {
	d := newDialer(t, upperCaseHandler, tagged)
	c, err := ondari.Connect(context.Background(), d, tagged)
	require.NoError(t, err)
	defer c.Close()

	time.Sleep(2 * idle)

	_, err = c.Send(context.Background(), []byte("x"))
	assert.NoError(t, err)
	assert.Empty(t, d.closed)
}

func TestServeConnIdleTimeout(t *testing.T) {
	a, b := channel.Pipe()
	defer a.Close()
	done := serve(t, b, upperCaseHandler, ondari.WithIdleTimeout(idle))

	select {
	case err := <-done:
		assert.ErrorIs(t, err, ondari.ErrIdle)
	case <-time.After(2 * time.Second):
		t.Fatal("the idle channel was not closed")
	}
	_, err := a.Read(make([]byte, 1))
	assert.Error(t, err)
}

func TestServeConnIdleTimeoutSparesActiveClients(t *testing.T) {
	slow := func(_ context.Context, r []byte) ([]byte, error) {
		time.Sleep(2 * idle)
		return r, nil
	}
	a, b := channel.Pipe()
	serve(t, b, ondari.HandlerFunc(slow), ondari.Options(tagged, ondari.WithIdleTimeout(idle)))
	c, err := ondari.NewClient(a, tagged)
	require.NoError(t, err)
	defer c.Close()

	for range 3 {
		_, err := c.Send(context.Background(), []byte("x"))
		require.NoError(t, err)
		time.Sleep(idle / 4)
	}
}

func TestServeIdleTimeoutIsPerChannel(t *testing.T) {
	d := newDialer(t, upperCaseHandler, ondari.Options(tagged, ondari.WithIdleTimeout(idle)))
	quiet, err := ondari.Connect(context.Background(), d, tagged)
	require.NoError(t, err)
	defer quiet.Close()
	busy, err := ondari.Connect(context.Background(), d, tagged)
	require.NoError(t, err)
	defer busy.Close()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		deadline := time.Now().Add(4 * idle)
		for time.Now().Before(deadline) {
			_, err := busy.Send(context.Background(), []byte("x"))
			assert.NoError(t, err)
			time.Sleep(idle / 4)
		}
	}()

	assert.Eventually(t, func() bool { return quiet.Err() != nil }, 2*time.Second, 10*time.Millisecond)
	wg.Wait()
	assert.NoError(t, busy.Err())
}
