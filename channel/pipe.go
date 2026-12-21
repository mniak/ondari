package channel

import (
	"io"
	"os"
	"sync"
	"time"
)

type queue struct {
	mu           sync.Mutex
	cond         *sync.Cond
	buf          []byte
	writerClosed bool
	readerClosed bool
	deadline     time.Time
	timer        *time.Timer
}

func newQueue() *queue {
	q := &queue{}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *queue) write(p []byte) (int, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.writerClosed || q.readerClosed {
		return 0, io.ErrClosedPipe
	}
	q.buf = append(q.buf, p...)
	q.cond.Broadcast()
	return len(p), nil
}

func (q *queue) expired() bool {
	return !q.deadline.IsZero() && !time.Now().Before(q.deadline)
}

func (q *queue) read(p []byte) (int, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.buf) == 0 && !q.writerClosed && !q.readerClosed && !q.expired() {
		q.cond.Wait()
	}
	if q.readerClosed {
		return 0, io.ErrClosedPipe
	}
	if len(q.buf) == 0 {
		if q.expired() {
			return 0, os.ErrDeadlineExceeded
		}
		return 0, io.EOF
	}
	n := copy(p, q.buf)
	q.buf = q.buf[n:]
	return n, nil
}

func (q *queue) setDeadline(t time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.deadline = t
	if q.timer != nil {
		q.timer.Stop()
		q.timer = nil
	}
	if !t.IsZero() {
		q.timer = time.AfterFunc(time.Until(t), func() {
			q.mu.Lock()
			defer q.mu.Unlock()
			q.cond.Broadcast()
		})
	}
	q.cond.Broadcast()
}

func (q *queue) closeWriter() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.writerClosed = true
	q.cond.Broadcast()
}

func (q *queue) closeReader() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.readerClosed = true
	q.cond.Broadcast()
}

type End struct {
	in  *queue
	out *queue
}

func Pipe() (*End, *End) {
	ab, ba := newQueue(), newQueue()
	return &End{in: ba, out: ab}, &End{in: ab, out: ba}
}

func (e *End) Read(p []byte) (int, error)  { return e.in.read(p) }
func (e *End) Write(p []byte) (int, error) { return e.out.write(p) }

func (e *End) Close() error {
	e.out.closeWriter()
	e.in.closeReader()
	return nil
}

func (e *End) SetDeadline(t time.Time) error {
	e.in.setDeadline(t)
	return nil
}

func (e *End) SetReadDeadline(t time.Time) error {
	e.in.setDeadline(t)
	return nil
}

func (e *End) SetWriteDeadline(time.Time) error {
	return nil
}
