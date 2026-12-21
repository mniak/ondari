package framing_test

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/mniak/ondari/framing"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type seen struct {
	dir   framing.Direction
	frame string
}

func TestObserveSeesSuccessfulFramesOnly(t *testing.T) {
	var log []seen
	record := func(dir framing.Direction, frame []byte) { log = append(log, seen{dir, string(frame)}) }

	rw, out := newDuplex([]byte{2, 'h', 'i', 5, 'x'})
	f := framing.Observe(framing.LengthPrefix(framing.Uint8), record)(rw)

	got, err := f.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, "hi", string(got))
	_, err = f.ReadFrame()
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)

	require.NoError(t, f.WriteFrame([]byte("ok")))
	assert.ErrorIs(t, f.WriteFrame(make([]byte, 300)), framing.ErrRejected)

	assert.Equal(t, []byte{2, 'o', 'k'}, out.Bytes())
	assert.Equal(t, []seen{{framing.Inbound, "hi"}, {framing.Outbound, "ok"}}, log)
}

func TestObserveCallsEveryObserver(t *testing.T) {
	var a, b int
	rw, _ := newDuplex([]byte("x;"))
	f := framing.Observe(framing.Terminated(framing.Byte(';')),
		func(framing.Direction, []byte) { a++ },
		func(framing.Direction, []byte) { b++ },
	)(rw)

	_, err := f.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, 1, a)
	assert.Equal(t, 1, b)
}

func TestObserveWithoutObserversKeepsTheFactory(t *testing.T) {
	rw, _ := newDuplex([]byte("abc"))
	f := framing.Observe(framing.Raw(0))(rw)
	got, err := f.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, "abc", string(got))
}

func TestObserveIgnoresReadErrors(t *testing.T) {
	called := false
	rw := &duplex{Reader: iotestErr{errors.New("boom")}, Writer: io.Discard}
	f := framing.Observe(framing.Raw(0), func(framing.Direction, []byte) { called = true })(rw)

	_, err := f.ReadFrame()

	assert.Error(t, err)
	assert.False(t, called)
}

type iotestErr struct{ err error }

func (r iotestErr) Read([]byte) (int, error) { return 0, r.err }

func TestDump(t *testing.T) {
	var buf bytes.Buffer
	dump := framing.Dump(&buf)

	dump(framing.Outbound, []byte("AB"))
	dump(framing.Inbound, []byte{0xff})

	out := buf.String()
	assert.Contains(t, out, ">> 2 bytes\n00000000  41 42")
	assert.Contains(t, out, "<< 1 bytes\n00000000  ff")
}

func TestDumpIsSafeForConcurrentUse(t *testing.T) {
	var buf bytes.Buffer
	dump := framing.Dump(&buf)

	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dump(framing.Outbound, []byte("0123456789"))
		}()
	}
	wg.Wait()

	assert.Equal(t, 50, strings.Count(buf.String(), ">> 10 bytes\n"))
}

func TestDirectionString(t *testing.T) {
	assert.Equal(t, "in", framing.Inbound.String())
	assert.Equal(t, "out", framing.Outbound.String())
	assert.Equal(t, "Direction(9)", framing.Direction(9).String())
}
