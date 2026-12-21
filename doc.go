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
// and handed over as [io.ReadWriteCloser]. The [github.com/mniak/ondari/tcp]
// package opens them over TCP, with or without TLS, and the
// [github.com/mniak/ondari/channel] package offers in-memory channels
// ([github.com/mniak/ondari/channel.Pipe],
// [github.com/mniak/ondari/channel.Listen]) and tracing.
//
// # Assembling a protocol
//
// The framing and mux are chosen with [WithFraming] and [WithMux], and can be
// grouped with [Options] so that one value configures both sides:
//
//	protocol := ondari.Options(
//		ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)),
//		ondari.WithMux(mux.IDPrefix(4)),
//	)
//
// Without options, a channel uses [framing.Raw] with a zero buffer size and
// [mux.Sequential]. Later options override earlier ones.
//
// # Quick start: client
//
// [NewClient] wraps a channel that is already open; [Dial] opens channels
// through a [Dialer] and can reconnect with [WithReconnect]:
//
//	client, err := ondari.NewClient(conn, protocol)
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//	response, err := client.Do(ctx, []byte("hello"))
//
// Typed messages go through [github.com/mniak/ondari/codec.NewClient].
//
// # Quick start: server
//
// [ServeConn] serves a single channel, and [Serve] serves every channel an
// [Acceptor] hands over, such as a [*github.com/mniak/ondari/channel.Listener]
// or a [*github.com/mniak/ondari/tcp.Listener]:
//
//	handler := ondari.HandlerFunc(func(ctx context.Context, request []byte) ([]byte, error) {
//		return bytes.ToUpper(request), nil
//	})
//	err := ondari.Serve(ctx, listener, handler, protocol)
//
// Typed handlers are built with [github.com/mniak/ondari/codec.Handler].
//
// # Interfaces and functions
//
// Every extension point is an interface with a single method, paired with a
// function type that implements it, as [net/http.Handler] is paired with
// [net/http.HandlerFunc]: [Handler] and [HandlerFunc], [Middleware] and
// [MiddlewareFunc], [ErrorResponder] and [ErrorResponderFunc], [Dialer] and
// [DialerFunc], [Backoff] and [BackoffFunc]. The subpackages follow the same
// rule. Types with state implement the interface, and a converted function is
// enough for anything else.
//
// # Middleware and forwarding
//
// A [Middleware] wraps a [Handler]. The same middleware works on both sides,
// because a client wraps its requests like a handler. [WithMiddleware] installs
// middleware, [Chain] applies it by hand, and [Timeout] and [Log] are provided.
// [Forward] turns any [Doer], such as a [*Client], into a handler, which makes
// a proxy a server whose handler forwards to a client.
//
// # Error semantics
//
// Every error returned by [Client.Do] says whether the request may have reached
// the peer:
//
//   - [ErrNotSent]: nothing was written. The client was closed or broken, the
//     context ended first, the framing rejected the request, no correlation id
//     was free, or no connection could be made. Sending again is safe.
//   - [ErrNoResponse]: the request was written, or writing it started, and no
//     response came, because the context ended or the channel broke. The peer
//     may have acted on it, so send again only if the operation is idempotent.
//
// Test for them with [errors.Is]. The original cause is kept, so
// errors.Is(err, context.DeadlineExceeded) still works. [ErrClosed], [ErrIdle]
// and [ErrUnavailable] are reported wrapped in [ErrNotSent] by [Client.Do].
//
// # Reconnecting and idle timeout
//
// With [WithReconnect], a client created by [Dial] replaces a broken channel on
// the next request; only one dial runs at a time, and a request that failed
// with [ErrNotSent] because the channel had broken is sent once more on the new
// channel. A request that may have been sent is never repeated.
// [WithIdleTimeout] closes channels that had no request in flight for a while.
//
// # Concurrency
//
// [Client.Do], [Client.Err] and [Client.Close] are safe for concurrent use, and
// Close may run while requests are in flight. Options, framing factories, mux
// strategies and codecs are plain values that may be shared by any number of
// channels. Handlers must be safe for concurrent calls, since [Serve] and most
// mux strategies call them from several goroutines, and should return when
// their context ends, because shutdown waits for them. Channels must allow Read
// and Write at the same time and make Close unblock pending calls, as
// [net.Conn] does; an [Acceptor] must make Close unblock a pending Accept.
//
// # Logging
//
// Nothing is logged unless [WithLogger] is given; the package never writes to
// the global logger, standard output or standard error.
package ondari
