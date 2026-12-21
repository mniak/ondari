// Package channel provides utilities for channels, the io.ReadWriteCloser
// values that carry the bytes of a protocol built with ondari.
//
// # In-memory channels
//
// [Pipe] returns two connected ends of an in-memory channel. Unlike
// [io.Pipe], writes are buffered and never block, and the ends support read
// deadlines, so a request can be interrupted by its context as on a socket.
//
// [Listen] returns an in-memory [Listener]. Its Accept method makes it an
// acceptor for ondari.Serve, and its Dial method fits ondari.Dialer, so a
// client and a server can be connected without a network, as in tests:
//
//	ln := channel.Listen()
//	go ondari.Serve(ctx, ln, handler, protocol)
//	client, err := ondari.Dial(ctx, ln.Dial, protocol)
//
// # Tracing
//
// [Trace] wraps a channel and reports every read, write and close to a
// function as an [Event], keeping the deadlines of the wrapped channel.
// Tracing sees the raw bytes, before any framing, which helps when frames
// never form. [TraceTo] writes each event as hex and quoted text, and
// [TraceToLogger] logs it; [Event] implements [log/slog.LogValuer].
//
// # Concurrency
//
// [End] and [Listener] are safe for concurrent use. Read and Write may run
// at the same time, and Close unblocks a pending Read or Accept, which is
// what ondari expects of channels and acceptors. A [Traced] channel is as
// safe as the channel it wraps and the function it reports to.
//
// # Errors
//
// A closed [End] fails with [io.ErrClosedPipe], a read past its deadline
// with [os.ErrDeadlineExceeded], and a read from an end whose peer was
// closed returns [io.EOF] once the buffered bytes are consumed. A closed
// [Listener] fails with [ErrListenerClosed]. The deadline methods of
// [Traced] return [ErrNoDeadline] when the wrapped channel lacks them.
package channel
