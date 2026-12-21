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

// End is one end of an in-memory, full-duplex channel created by [Pipe].
// Bytes written to one end are read from the other, in order.
//
// Writes never block: each End buffers what was written to it without limit
// until the peer reads it. A Read returns as soon as some bytes are buffered,
// possibly fewer than len(p), and blocks while none are.
//
// Read and Write may be called at the same time from different goroutines,
// and [End.Close] unblocks a pending Read, as with a net.Conn. End is safe
// for concurrent use.
type End struct {
	in  *queue
	out *queue
}

// Pipe returns two connected ends of an in-memory channel. Unlike
// [io.Pipe], the ends buffer writes and support read deadlines, so a
// request can be interrupted by its context in the same way as on a socket.
func Pipe() (*End, *End) {
	ab, ba := newQueue(), newQueue()
	return &End{in: ba, out: ab}, &End{in: ab, out: ba}
}

// Read reads bytes written by the peer. It blocks until at least one byte
// is available, and then returns at most len(p) bytes.
//
// When nothing is buffered, Read returns [io.EOF] once the peer has been
// closed, and [os.ErrDeadlineExceeded] once the read deadline has passed.
// Bytes already buffered are still returned after either happens. Once this
// end has been closed, Read returns [io.ErrClosedPipe], even if bytes remain
// buffered.
func (e *End) Read(p []byte) (int, error) { return e.in.read(p) }

// Write sends p to the peer. It never blocks and either writes all of p or
// nothing. It returns [io.ErrClosedPipe] if this end or the peer has been
// closed. Write deadlines are not supported.
func (e *End) Write(p []byte) (int, error) { return e.out.write(p) }

// Close closes this end. Pending and later reads on this end fail with
// [io.ErrClosedPipe], as do later writes on either end. The peer reads any
// bytes still buffered for it and then gets [io.EOF]. Close is idempotent
// and always returns nil.
func (e *End) Close() error {
	e.out.closeWriter()
	e.in.closeReader()
	return nil
}

// SetDeadline sets the read deadline, like [End.SetReadDeadline]. Writes
// have no deadline, since they never block. It always returns nil.
func (e *End) SetDeadline(t time.Time) error {
	e.in.setDeadline(t)
	return nil
}

// SetReadDeadline sets the time after which a Read that finds nothing
// buffered fails with [os.ErrDeadlineExceeded]. It affects pending reads as
// well as later ones; moving the deadline into the future lets reads block
// again. The zero time means no deadline. It always returns nil.
func (e *End) SetReadDeadline(t time.Time) error {
	e.in.setDeadline(t)
	return nil
}

// SetWriteDeadline does nothing and returns nil, since writes never block.
func (e *End) SetWriteDeadline(time.Time) error {
	return nil
}
