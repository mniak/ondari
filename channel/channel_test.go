package channel_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/mniak/ondari/channel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPipeCarriesBytesBothWays(t *testing.T) {
	a, b := channel.Pipe()
	defer a.Close()
	defer b.Close()

	_, err := a.Write([]byte("ping"))
	require.NoError(t, err)
	got := make([]byte, 4)
	_, err = io.ReadFull(b, got)
	require.NoError(t, err)
	assert.Equal(t, "ping", string(got))

	_, err = b.Write([]byte("pong"))
	require.NoError(t, err)
	_, err = io.ReadFull(a, got)
	require.NoError(t, err)
	assert.Equal(t, "pong", string(got))
}

func TestPipeClose(t *testing.T) {
	a, b := channel.Pipe()
	require.NoError(t, a.Close())

	_, err := b.Read(make([]byte, 1))
	assert.ErrorIs(t, err, io.EOF)
	_, err = a.Write([]byte("x"))
	assert.ErrorIs(t, err, io.ErrClosedPipe)
	_, err = a.Read(make([]byte, 1))
	assert.ErrorIs(t, err, io.ErrClosedPipe)
}

func TestPipeReadDeadline(t *testing.T) {
	a, b := channel.Pipe()
	defer a.Close()
	defer b.Close()

	require.NoError(t, a.SetReadDeadline(time.Now().Add(30*time.Millisecond)))
	start := time.Now()
	_, err := a.Read(make([]byte, 1))
	assert.ErrorIs(t, err, os.ErrDeadlineExceeded)
	assert.Less(t, time.Since(start), 2*time.Second)

	require.NoError(t, a.SetDeadline(time.Time{}))
	_, err = b.Write([]byte("x"))
	require.NoError(t, err)
	_, err = a.Read(make([]byte, 1))
	assert.NoError(t, err)
}

func TestListener(t *testing.T) {
	ln := channel.Listen()

	accepted := make(chan io.ReadWriteCloser, 1)
	go func() {
		c, err := ln.Accept()
		if err == nil {
			accepted <- c
		}
	}()
	client, err := ln.Dial(context.Background())
	require.NoError(t, err)
	server := <-accepted

	_, err = client.Write([]byte("hi"))
	require.NoError(t, err)
	got := make([]byte, 2)
	_, err = io.ReadFull(server, got)
	require.NoError(t, err)
	assert.Equal(t, "hi", string(got))

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err = ln.Dial(ctx)
	assert.ErrorIs(t, err, context.DeadlineExceeded)

	require.NoError(t, ln.Close())
	require.NoError(t, ln.Close())
	_, err = ln.Accept()
	assert.ErrorIs(t, err, channel.ErrListenerClosed)
	_, err = ln.Dial(context.Background())
	assert.ErrorIs(t, err, channel.ErrListenerClosed)
}

type recorder struct {
	mu     sync.Mutex
	events []channel.Event
}

func (r *recorder) record(e channel.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, e)
}

func TestTraceReportsTraffic(t *testing.T) {
	a, b := channel.Pipe()
	defer b.Close()
	var rec recorder
	traced := channel.Trace(a, channel.TracerFunc(rec.record))

	_, err := traced.Write([]byte("out"))
	require.NoError(t, err)
	_, err = b.Write([]byte("in"))
	require.NoError(t, err)
	buf := make([]byte, 8)
	n, err := traced.Read(buf)
	require.NoError(t, err)
	buf[0] = 'X'
	require.NoError(t, traced.Close())

	require.Len(t, rec.events, 3)
	assert.Equal(t, channel.Sent, rec.events[0].Direction)
	assert.Equal(t, "out", string(rec.events[0].Data))
	assert.Equal(t, channel.Received, rec.events[1].Direction)
	assert.Equal(t, "in", string(rec.events[1].Data[:n]))
	assert.Equal(t, channel.Closed, rec.events[2].Direction)
}

func TestTraceReportsErrors(t *testing.T) {
	a, b := channel.Pipe()
	var rec recorder
	traced := channel.Trace(a, channel.TracerFunc(rec.record))
	b.Close()

	_, err := traced.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)

	require.Len(t, rec.events, 1)
	assert.ErrorIs(t, rec.events[0].Err, io.EOF)
}

func TestTraceKeepsDeadlines(t *testing.T) {
	a, b := channel.Pipe()
	defer b.Close()
	traced := channel.Trace(a, channel.TracerFunc(func(channel.Event) {}))

	require.NoError(t, traced.SetReadDeadline(time.Now().Add(20*time.Millisecond)))
	_, err := traced.Read(make([]byte, 1))
	assert.ErrorIs(t, err, os.ErrDeadlineExceeded)

	r, w := io.Pipe()
	defer r.Close()
	plain := channel.Trace(struct {
		io.Reader
		io.WriteCloser
	}{r, w}, channel.TracerFunc(func(channel.Event) {}))
	assert.ErrorIs(t, plain.SetDeadline(time.Now()), channel.ErrNoDeadline)
	assert.ErrorIs(t, plain.SetReadDeadline(time.Now()), channel.ErrNoDeadline)
	assert.ErrorIs(t, plain.SetWriteDeadline(time.Now()), channel.ErrNoDeadline)
}

func TestTraceTo(t *testing.T) {
	a, b := channel.Pipe()
	defer b.Close()
	var out bytes.Buffer
	traced := channel.Trace(a, channel.TraceTo(&out))

	_, err := traced.Write([]byte("A1\x02"))
	require.NoError(t, err)

	assert.Equal(t, "sent 3 bytes\n  hex:  413102\n  text: \"A1\\x02\"\n", out.String())
}

func TestTraceToLogger(t *testing.T) {
	a, b := channel.Pipe()
	defer b.Close()
	var out bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&out, nil))
	traced := channel.Trace(a, channel.TraceToLogger(logger, slog.LevelInfo))

	_, err := traced.Write([]byte("hi"))
	require.NoError(t, err)

	var entry struct {
		Event struct {
			Direction string `json:"direction"`
			Bytes     int    `json:"bytes"`
			Hex       string `json:"hex"`
			Text      string `json:"text"`
		} `json:"event"`
	}
	require.NoError(t, json.Unmarshal(out.Bytes(), &entry), out.String())
	assert.Equal(t, "sent", entry.Event.Direction)
	assert.Equal(t, 2, entry.Event.Bytes)
	assert.Equal(t, "6869", entry.Event.Hex)
	assert.Equal(t, `"hi"`, entry.Event.Text)
}

func TestEventLogValueWithError(t *testing.T) {
	v := channel.Event{Direction: channel.Received, Err: errors.New("boom")}.LogValue()
	assert.Contains(t, v.String(), "boom")
	assert.Equal(t, "unknown", channel.Direction(42).String())
}
