package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/ergochat/readline"
	"github.com/mniak/ondari"
	"github.com/mniak/ondari/channel"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func serveEcho(t *testing.T, protocol ondari.Protocol) *channel.Listener {
	t.Helper()
	listener := channel.Listen()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = ondari.Serve(ctx, listener, ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
			return append([]byte("echo:"), request...), nil
		}), protocol)
	}()
	t.Cleanup(func() {
		cancel()
		listener.Close()
		<-done
	})
	return listener
}

func runREPL(t *testing.T, input string, cfg Config) string {
	t.Helper()
	var out bytes.Buffer
	err := RunREPL(context.Background(), strings.NewReader(input), &out, cfg)
	require.NoError(t, err)
	return out.String()
}

func TestRunREPLText(t *testing.T) {
	protocol := ondari.NewProtocol(framing.LengthPrefix(framing.Uint16BE), mux.Sequential())
	listener := serveEcho(t, protocol)
	out := runREPL(t, "oi\n\nhello world\n", Config{Opener: listener, Protocol: protocol, Timeout: time.Second})
	assert.Equal(t, "> < echo:oi\n> > < echo:hello world\n> \n", out)
}

func TestRunREPLHex(t *testing.T) {
	protocol := ondari.NewProtocol(framing.LengthPrefix(framing.Uint16BE), mux.Sequential())
	listener := serveEcho(t, protocol)
	out := runREPL(t, "0a ff\nzz\n414\n", Config{Opener: listener, Protocol: protocol, Hex: true, Timeout: time.Second})
	assert.Equal(t, "> < 6563686F3A0AFF\n"+
		"> ! invalid hex: encoding/hex: invalid byte: U+007A 'z'\n"+
		"> ! invalid hex: encoding/hex: odd length hex string\n"+
		"> \n", out)
}

func TestRunREPLFramingRejectionKeepsGoing(t *testing.T) {
	protocol := ondari.NewProtocol(framing.Terminated([]byte(",")), mux.Sequential())
	listener := serveEcho(t, protocol)
	out := runREPL(t, "a,b\nab\n", Config{Opener: listener, Protocol: protocol, Timeout: time.Second})
	lines := strings.Split(out, "\n")
	require.Len(t, lines, 4)
	assert.True(t, strings.HasPrefix(lines[0], "> ! "), lines[0])
	assert.Contains(t, lines[0], "delimiter")
	assert.Equal(t, "> < echo:ab", lines[1])
}

func TestRunREPLConnectFails(t *testing.T) {
	opener := ondari.OpenerFunc(func(context.Context) (io.ReadWriteCloser, error) {
		return nil, errors.New("refused")
	})
	err := RunREPL(context.Background(), strings.NewReader(""), io.Discard, Config{Opener: opener, Protocol: ondari.NewProtocol(framing.LengthPrefix(framing.Uint16BE), mux.Sequential())})
	assert.EqualError(t, err, "refused")
}

type fakeReader struct {
	lines   []string
	errs    []error
	offered []string
	history []string
}

func (r *fakeReader) ReadLine(text string) (string, error) {
	r.offered = append(r.offered, text)
	if len(r.lines) == 0 {
		return "", io.EOF
	}
	line, err := r.lines[0], r.errs[0]
	r.lines, r.errs = r.lines[1:], r.errs[1:]
	return line, err
}

func (r *fakeReader) AddHistory(line string) { r.history = append(r.history, line) }
func (r *fakeReader) Status() io.Writer      { return io.Discard }
func (r *fakeReader) Close() error           { return nil }

type fakeSender struct {
	errs   map[string]error
	broken error
}

func (s *fakeSender) Send(_ context.Context, request []byte) ([]byte, error) {
	if err, ok := s.errs[string(request)]; ok {
		return nil, err
	}
	return request, nil
}

func (s *fakeSender) Err() error { return s.broken }

func TestLoopOffersRejectedLinesAgain(t *testing.T) {
	reader := &fakeReader{
		lines: []string{"bad", "zz", "timeout", "ok", "ok"},
		errs:  []error{nil, nil, nil, nil, nil},
	}
	sender := &fakeSender{errs: map[string]error{
		"bad":     fmt.Errorf("%w: %w", ondari.ErrNotSent, fmt.Errorf("%w: too big", framing.ErrRejected)),
		"timeout": fmt.Errorf("%w: %w", ondari.ErrNoResponse, context.DeadlineExceeded),
	}}
	var out bytes.Buffer
	err := Loop(context.Background(), reader, &out, sender, Config{Hex: false, Reconnect: true})
	require.NoError(t, err)
	assert.Equal(t, []string{"", "bad", "", "", "", ""}, reader.offered)
	assert.Equal(t, []string{"zz", "timeout", "ok"}, reader.history)
}

func TestLoopHexInvalidOffersLineAgain(t *testing.T) {
	reader := &fakeReader{lines: []string{"0g"}, errs: []error{nil}}
	var out bytes.Buffer
	require.NoError(t, Loop(context.Background(), reader, &out, &fakeSender{}, Config{Hex: true}))
	assert.Equal(t, []string{"", "0g"}, reader.offered)
	assert.Empty(t, reader.history)
}

func TestLoopInterrupt(t *testing.T) {
	reader := &fakeReader{
		lines: []string{"typed", "", "x", "", ""},
		errs:  []error{readline.ErrInterrupt, readline.ErrInterrupt, nil, readline.ErrInterrupt, readline.ErrInterrupt},
	}
	var out bytes.Buffer
	require.NoError(t, Loop(context.Background(), reader, &out, &fakeSender{}, Config{}))
	assert.Equal(t, "(press Ctrl-C again or Ctrl-D to exit)\n< x\n(press Ctrl-C again or Ctrl-D to exit)\n", out.String())
	assert.Empty(t, reader.lines)
}

func TestLoopStopsWhenConnectionIsLost(t *testing.T) {
	reader := &fakeReader{lines: []string{"a", "b"}, errs: []error{nil, nil}}
	sender := &fakeSender{
		errs:   map[string]error{"a": fmt.Errorf("%w: %w", ondari.ErrNoResponse, io.EOF)},
		broken: io.EOF,
	}
	err := Loop(context.Background(), reader, io.Discard, sender, Config{})
	assert.ErrorIs(t, err, io.EOF)
	assert.Equal(t, []string{"b"}, reader.lines)
}

func TestKeepLine(t *testing.T) {
	assert.True(t, KeepLine(fmt.Errorf("x: %w", framing.ErrRejected)))
	assert.True(t, KeepLine(fmt.Errorf("x: %w", ErrInvalidHex)))
	assert.False(t, KeepLine(ondari.ErrNoResponse))
	assert.False(t, KeepLine(context.DeadlineExceeded))
}

func TestLoopSkipsRepeatedHistory(t *testing.T) {
	reader := &fakeReader{lines: []string{"a", "a", "b", "a"}, errs: []error{nil, nil, nil, nil}}
	require.NoError(t, Loop(context.Background(), reader, io.Discard, &fakeSender{}, Config{}))
	assert.Equal(t, []string{"a", "b", "a"}, reader.history)
}
