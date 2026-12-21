package testchan_test

import (
	"io"
	"os"
	"testing"
	"time"

	"github.com/mniak/ondari/internal/testchan"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPairCarriesDataBothWays(t *testing.T) {
	a, b := testchan.Pair()

	_, err := a.Write([]byte("ab"))
	require.NoError(t, err)
	_, err = b.Write([]byte("ba"))
	require.NoError(t, err)

	buf := make([]byte, 2)
	_, err = io.ReadFull(b, buf)
	require.NoError(t, err)
	assert.Equal(t, "ab", string(buf))
	_, err = io.ReadFull(a, buf)
	require.NoError(t, err)
	assert.Equal(t, "ba", string(buf))
}

func TestCloseEndsBothSides(t *testing.T) {
	a, b := testchan.Pair()
	require.NoError(t, a.Close())

	_, err := b.Read(make([]byte, 1))
	assert.ErrorIs(t, err, io.EOF)
	_, err = a.Read(make([]byte, 1))
	assert.ErrorIs(t, err, io.ErrClosedPipe)
	_, err = a.Write([]byte("x"))
	assert.ErrorIs(t, err, io.ErrClosedPipe)
}

func TestCloseUnblocksAPendingRead(t *testing.T) {
	a, _ := testchan.Pair()
	done := make(chan error, 1)
	go func() {
		_, err := a.Read(make([]byte, 1))
		done <- err
	}()
	time.Sleep(20 * time.Millisecond)

	require.NoError(t, a.Close())

	select {
	case err := <-done:
		assert.ErrorIs(t, err, io.ErrClosedPipe)
	case <-time.After(5 * time.Second):
		t.Fatal("read was not released")
	}
}

func TestDeadlineInterruptsAPendingRead(t *testing.T) {
	a, _ := testchan.PairWithDeadlines()
	done := make(chan error, 1)
	go func() {
		_, err := a.Read(make([]byte, 1))
		done <- err
	}()
	time.Sleep(20 * time.Millisecond)

	require.NoError(t, a.SetDeadline(time.Now()))

	select {
	case err := <-done:
		assert.ErrorIs(t, err, os.ErrDeadlineExceeded)
	case <-time.After(5 * time.Second):
		t.Fatal("read was not released")
	}
}

func TestFutureDeadlineFires(t *testing.T) {
	a, _ := testchan.PairWithDeadlines()
	require.NoError(t, a.SetReadDeadline(time.Now().Add(30*time.Millisecond)))

	start := time.Now()
	_, err := a.Read(make([]byte, 1))

	assert.ErrorIs(t, err, os.ErrDeadlineExceeded)
	assert.Less(t, time.Since(start), 3*time.Second)
}

func TestClearingTheDeadlineMakesTheChannelUsableAgain(t *testing.T) {
	a, b := testchan.PairWithDeadlines()
	require.NoError(t, a.SetDeadline(time.Unix(1, 0)))
	_, err := a.Read(make([]byte, 1))
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)

	require.NoError(t, a.SetDeadline(time.Time{}))
	_, err = b.Write([]byte("z"))
	require.NoError(t, err)
	buf := make([]byte, 1)
	_, err = a.Read(buf)

	require.NoError(t, err)
	assert.Equal(t, "z", string(buf))
	assert.Len(t, a.DeadlineCalls(), 2)
	assert.NoError(t, a.SetWriteDeadline(time.Now()))
}

func TestBufferedDataIsReadEvenPastTheDeadline(t *testing.T) {
	a, b := testchan.PairWithDeadlines()
	_, err := b.Write([]byte("q"))
	require.NoError(t, err)
	require.NoError(t, a.SetDeadline(time.Unix(1, 0)))

	buf := make([]byte, 1)
	_, err = a.Read(buf)

	require.NoError(t, err)
	assert.Equal(t, "q", string(buf))
}
