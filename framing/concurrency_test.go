package framing_test

import (
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/internal/testchan"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	goroutines         = 16
	framesPerGoroutine = 40
)

func concurrencyFactories() map[string]framing.Factory {
	return map[string]framing.Factory{
		"length prefix":   framing.LengthPrefix(framing.Uint16BE),
		"terminated":      framing.Terminated(framing.Byte('\n')),
		"terminated kept": framing.Terminated(framing.Byte('\n'), framing.KeepDelimiters()),
		"enclosed":        framing.Enclosed(framing.Byte('['), framing.Byte(']')),
		"enclosed string": framing.Enclosed(framing.String("BEGIN"), framing.String("END")),
		"fixed":           framing.Fixed(8),
		"prefixed":        framing.Prefixed(4, framing.Enclosed(framing.Byte('<'), framing.Byte('>'))),
		"observed":        framing.Observe(framing.LengthPrefix(framing.Uint16BE), framing.ObserverFunc(func(framing.Direction, []byte) {})),
	}
}

func frameFor(name string, g, i int) []byte {
	frame := []byte(fmt.Sprintf("g%02d-%04d", g, i))
	if name == "terminated kept" {
		frame = append(frame, '\n')
	}
	return frame
}

func expected(name string) []string {
	var all []string
	for g := range goroutines {
		for i := range framesPerGoroutine {
			all = append(all, string(frameFor(name, g, i)))
		}
	}
	slices.Sort(all)
	return all
}

func withTimeout(t *testing.T, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not finish", what)
	}
}

func TestConcurrentWritersNeverInterleaveFrames(t *testing.T) {
	for name, factory := range concurrencyFactories() {
		t.Run(name, func(t *testing.T) {
			a, b := testchan.Pair()
			defer a.Close()
			writer, reader := factory.NewFramer(a), factory.NewFramer(b)

			var wg sync.WaitGroup
			for g := range goroutines {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := range framesPerGoroutine {
						assert.NoError(t, writer.WriteFrame(frameFor(name, g, i)))
					}
				}()
			}

			var got []string
			withTimeout(t, "reading", func() {
				for range goroutines * framesPerGoroutine {
					frame, err := reader.ReadFrame()
					require.NoError(t, err)
					got = append(got, string(frame))
				}
			})
			wg.Wait()

			slices.Sort(got)
			assert.Equal(t, expected(name), got)
		})
	}
}

func TestConcurrentReadersEachGetWholeFrames(t *testing.T) {
	for name, factory := range concurrencyFactories() {
		t.Run(name, func(t *testing.T) {
			a, b := testchan.Pair()
			writer, reader := factory.NewFramer(a), factory.NewFramer(b)
			for g := range goroutines {
				for i := range framesPerGoroutine {
					require.NoError(t, writer.WriteFrame(frameFor(name, g, i)))
				}
			}
			require.NoError(t, a.Close())

			var mu sync.Mutex
			var got []string
			var wg sync.WaitGroup
			for range goroutines {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for {
						frame, err := reader.ReadFrame()
						if errors.Is(err, io.EOF) {
							return
						}
						if !assert.NoError(t, err) {
							return
						}
						mu.Lock()
						got = append(got, string(frame))
						mu.Unlock()
					}
				}()
			}
			withTimeout(t, "readers", wg.Wait)

			slices.Sort(got)
			assert.Equal(t, expected(name), got)
		})
	}
}

func TestReadingAndWritingAtTheSameTime(t *testing.T) {
	for name, factory := range concurrencyFactories() {
		t.Run(name, func(t *testing.T) {
			a, b := testchan.Pair()
			defer a.Close()
			defer b.Close()
			left, right := factory.NewFramer(a), factory.NewFramer(b)

			go func() {
				for {
					frame, err := right.ReadFrame()
					if err != nil {
						return
					}
					if right.WriteFrame(frame) != nil {
						return
					}
				}
			}()

			var wg sync.WaitGroup
			for g := range goroutines {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := range framesPerGoroutine {
						assert.NoError(t, left.WriteFrame(frameFor(name, g, i)))
					}
				}()
			}

			var got []string
			withTimeout(t, "echo", func() {
				for range goroutines * framesPerGoroutine {
					frame, err := left.ReadFrame()
					require.NoError(t, err)
					got = append(got, string(frame))
				}
			})
			wg.Wait()

			slices.Sort(got)
			assert.Equal(t, expected(name), got)
		})
	}
}

func TestRawIsSafeUnderConcurrentUse(t *testing.T) {
	a, b := testchan.Pair()
	writer, reader := framing.Raw(16).NewFramer(a), framing.Raw(16).NewFramer(b)

	var wg sync.WaitGroup
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range framesPerGoroutine {
				assert.NoError(t, writer.WriteFrame([]byte("12345678")))
			}
		}()
	}

	var total atomic.Int64
	var readers sync.WaitGroup
	for range goroutines {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				frame, err := reader.ReadFrame()
				if err != nil {
					return
				}
				total.Add(int64(len(frame)))
			}
		}()
	}
	wg.Wait()
	require.NoError(t, a.Close())
	withTimeout(t, "readers", readers.Wait)

	assert.Equal(t, int64(goroutines*framesPerGoroutine*8), total.Load())
}

func TestObserversGetTheirOwnCopy(t *testing.T) {
	rw, out := newDuplex([]byte{0, 2, 'h', 'i'})
	vandal := framing.ObserverFunc(func(_ framing.Direction, frame []byte) {
		for i := range frame {
			frame[i] = 'X'
		}
	})
	f := framing.Observe(framing.LengthPrefix(framing.Uint16BE), vandal).NewFramer(rw)

	got, err := f.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, "hi", string(got))

	payload := []byte("ok")
	require.NoError(t, f.WriteFrame(payload))
	assert.Equal(t, "ok", string(payload))
	assert.Equal(t, []byte{0, 2, 'o', 'k'}, out.Bytes())
}

func TestObserversSeeFramesInWireOrder(t *testing.T) {
	a, b := testchan.Pair()
	defer b.Close()
	var mu sync.Mutex
	var seen []string
	record := framing.ObserverFunc(func(_ framing.Direction, frame []byte) {
		mu.Lock()
		seen = append(seen, string(frame))
		mu.Unlock()
	})
	writer := framing.Observe(framing.Terminated(framing.Byte('\n')), record).NewFramer(a)
	reader := framing.Terminated(framing.Byte('\n')).NewFramer(b)

	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range framesPerGoroutine {
				assert.NoError(t, writer.WriteFrame(frameFor("", g, i)))
			}
		}()
	}
	wg.Wait()
	require.NoError(t, a.Close())

	var wire []string
	for {
		frame, err := reader.ReadFrame()
		if err != nil {
			break
		}
		wire = append(wire, string(frame))
	}
	assert.Equal(t, wire, seen)
}

func TestDumpSharedByManyFramers(t *testing.T) {
	var buf safeWriter
	dump := framing.Dump(&buf)

	var wg sync.WaitGroup
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			a, b := testchan.Pair()
			defer a.Close()
			defer b.Close()
			f := framing.Observe(framing.LengthPrefix(framing.Uint8), dump).NewFramer(a)
			for range framesPerGoroutine {
				assert.NoError(t, f.WriteFrame([]byte("0123456789")))
			}
		}()
	}
	wg.Wait()

	assert.Equal(t, goroutines*framesPerGoroutine, buf.count(">> 10 bytes\n"))
}

type safeWriter struct {
	mu   sync.Mutex
	data []byte
}

func (w *safeWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.data = append(w.data, p...)
	return len(p), nil
}

func (w *safeWriter) count(s string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := 0
	for i := 0; i+len(s) <= len(w.data); i++ {
		if string(w.data[i:i+len(s)]) == s {
			n++
		}
	}
	return n
}
