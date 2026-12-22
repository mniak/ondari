// Package ondari provides building blocks for request/response protocols over
// any byte channel.
//
// A protocol is assembled from independent layers, and an application picks
// one piece of each:
//
//   - Channel: any [io.ReadWriteCloser]; decides where the bytes travel.
//   - Framing ([framing]): decides where each message starts and ends.
//   - Mux ([mux]): decides which response belongs to which request.
//   - Codec ([github.com/mniak/ondari/codec]): decides how application values
//     become bytes and back.
//
// The core packages do no networking. Channels are opened by the application
// and handed over as [io.ReadWriteCloser]. The
// [github.com/mniak/ondari/transport/tcp] package opens them over TCP, with or
// without TLS, and the other packages under transport open them over Unix
// sockets, subprocess stdio, serial ports and WebSocket. The
// [github.com/mniak/ondari/channel] package offers in-memory channels
// ([github.com/mniak/ondari/channel.Pipe],
// [github.com/mniak/ondari/channel.Listen]) and tracing.
//
// # Assembling a protocol
//
// A [Protocol] is what both ends must agree on: the framing and the mux. It
// is built with [NewProtocol], both required, and the same value is given to
// the client and to the server:
//
//	protocol := ondari.NewProtocol(framing.LengthPrefix(framing.Uint16BE), mux.TagPrefix(4))
//
// Everything else is the local policy of one side, such as timeouts,
// reconnection, logging or middleware, and is given as options after the
// protocol, in the same call.
//
// # Quick start: client
//
// [NewClient] wraps a channel that is already open; [Connect] opens channels
// through an [Opener] and can reconnect with [WithReconnect]:
//
//	client, err := ondari.NewClient(conn, protocol)
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//	response, err := client.Send(ctx, []byte("hello"))
//
// Typed messages go through [github.com/mniak/ondari/codec.NewClient].
//
// # Quick start: server
//
// [ServeConn] serves a single channel, and [Serve] serves every channel an
// [Acceptor] hands over, such as a [*github.com/mniak/ondari/channel.Listener]
// or a [*github.com/mniak/ondari/transport/tcp.Listener]:
//
//	handler := ondari.HandlerFunc(func(ctx context.Context, request []byte) ([]byte, error) {
//		return bytes.ToUpper(request), nil
//	})
//	err := ondari.Serve(ctx, listener, handler, protocol)
//
// A channel that can only be open once, such as a serial port, is served
// with [Single], which opens it again whenever the previous one closes:
//
//	err := ondari.Serve(ctx, ondari.Single(port), handler, protocol)
//
// # Openers and acceptors
//
// An [Opener] opens one channel when asked, or fails; it never waits or
// retries. An [Acceptor] hands over channels as they arrive. Clients use
// openers through [Connect]; servers use acceptors through [Serve], and
// [Single] adapts an opener for them. None of this assumes a network: an
// opener may open a serial port, a pipe or an in-memory channel.
//
// Typed handlers are built with [github.com/mniak/ondari/codec.Handler].
//
// # Interfaces and functions
//
// Every extension point is an interface with a single method, paired with a
// function type that implements it, as [net/http.Handler] is paired with
// [net/http.HandlerFunc]: [Handler] and [HandlerFunc], [Middleware] and
// [MiddlewareFunc], [ErrorResponder] and [ErrorResponderFunc], [Opener] and
// [OpenerFunc], [Backoff] and [BackoffFunc]. The subpackages follow the same
// rule. Types with state implement the interface, and a converted function is
// enough for anything else.
//
// # Middleware and forwarding
//
// A [Middleware] wraps a [Handler]. The same middleware works on both sides,
// because a client wraps its requests like a handler. [WithMiddleware] installs
// middleware, [Chain] applies it by hand, and [Timeout] and [Log] are provided.
// [Forward] turns any [Sender], such as a [*Client], into a handler, which
// makes a proxy a server whose handler forwards to a client.
//
// # Error semantics
//
// Every error returned by [Client.Send] says whether the request may have
// reached the peer:
//
//   - [ErrNotSent]: nothing was written. The client was closed or broken, the
//     context ended first, the framing rejected the request, no tag
//     was free, or no connection could be made. Sending again is safe.
//   - [ErrNoResponse]: the request was written, or writing it started, and no
//     response came, because the context ended or the channel broke. The peer
//     may have acted on it, so send again only if the operation is idempotent.
//
// A request whose context ended while it waited for its turn to be written
// also matches [ErrChannelBusy]; the channel is not affected.
//
// Test for them with [errors.Is]. The original cause is kept, so
// errors.Is(err, context.DeadlineExceeded) still works. [ErrClosed], [ErrIdle]
// and [ErrUnavailable] are reported wrapped in [ErrNotSent] by [Client.Send].
//
// # Reconnecting and idle timeout
//
// With [WithReconnect], a client created by [Connect] replaces a broken channel
// on the next request; only one Open runs at a time, and a request that failed
// with [ErrNotSent] because the channel had broken is sent once more on the new
// channel. A request that may have been sent is never repeated.
// [WithIdleTimeout] closes channels that had no request in flight for a while.
//
// # Concurrency
//
// [Client.Send], [Client.Err] and [Client.Close] are safe for concurrent use,
// and Close may run while requests are in flight. Options, framing factories,
// mux strategies and codecs are plain values that may be shared by any number
// of channels. Handlers must be safe for concurrent calls, since [Serve] and
// most mux strategies call them from several goroutines, and should return when
// their context ends, because shutdown waits for them. Channels must allow Read
// and Write at the same time and make Close unblock pending calls, as
// [net.Conn] does; an [Acceptor] must make Close unblock a pending Accept.
//
// # Logging
//
// Nothing is logged unless [WithLogger] is given; the package never writes to
// the global logger, standard output or standard error.
package ondari
