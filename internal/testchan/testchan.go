package testchan

import (
	"io"
	"sync"
	"time"

	"github.com/mniak/ondari/channel"
)

type plain struct {
	end *channel.End
}

func (p plain) Read(b []byte) (int, error)  { return p.end.Read(b) }
func (p plain) Write(b []byte) (int, error) { return p.end.Write(b) }
func (p plain) Close() error                { return p.end.Close() }

func Pair() (io.ReadWriteCloser, io.ReadWriteCloser) {
	a, b := channel.Pipe()
	return plain{a}, plain{b}
}

type DeadlineEnd struct {
	*channel.End
	mu            sync.Mutex
	deadlineCalls []time.Time
}

func (e *DeadlineEnd) SetDeadline(t time.Time) error {
	e.mu.Lock()
	e.deadlineCalls = append(e.deadlineCalls, t)
	e.mu.Unlock()
	return e.End.SetDeadline(t)
}

func (e *DeadlineEnd) SetReadDeadline(t time.Time) error {
	return e.SetDeadline(t)
}

func (e *DeadlineEnd) DeadlineCalls() []time.Time {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]time.Time(nil), e.deadlineCalls...)
}

func PairWithDeadlines() (*DeadlineEnd, *DeadlineEnd) {
	a, b := channel.Pipe()
	return &DeadlineEnd{End: a}, &DeadlineEnd{End: b}
}
