# Changelog

## Unreleased

- New `ondari-repl` command, in its own module `github.com/mniak/ondari/cmd/ondari-repl`.
  It connects to a server over any transport, sends every typed line as a
  request, in text or hex, and shows the response. Lines refused by the framing
  stay in the prompt for editing. `ondari-repl --version` shows its version.
- REPL length prefixes explicitly select byte order with `lp2be` (big endian)
  or `lp2le` (little endian). The ambiguous `lp2` is rejected with guidance;
  replace it with `lp2be` to preserve its previous behavior.
- Fuzz tests for the framings, `mux.Prefix` and the parsing of `ondari-repl`.
- Every module is now released with the same version on a single commit, by
  `mage release`. The tasks of the repository are mage targets, listed by
  `mage -l`.

## v0.3.0

This release tells busy channels apart from other failures, lets `SkipVerify`
override trust sources, and cleans up the names and messages of errors. It
breaks the API of v0.2.0 in the renamed and removed errors listed below.

- New `ondari.ErrChannelBusy` (`mux.ErrChannelBusy`), matched by errors of
  requests whose context ended while they waited for their turn, because the
  channel was busy with other requests of the same client. These errors also
  match `ErrNotSent` and the error of the context, and the channel is not
  affected. A request that found the channel free never matches it.
- New `tcp.ErrInvalidTLSConfig`, matched by every error caused by invalid TLS
  options, to tell them apart from network errors.
- The documentation now says that a request giving up while still queued leaves
  the channel untouched with every mux, `Sequential` included.
- The README links to this changelog.
- Breaking: `tcp.ErrConflictingTrust` was removed. `tcp.SkipVerify` may now be
  given together with a trust source and overrides it: the connection succeeds
  whatever the certificate. With `tcp.InspectServerCertificate`, the certificate
  is still checked against the trust sources and the outcome reported, with
  `Skipped` set, without failing the handshake.
- Breaking: `framing.ErrTooLarge` was renamed to `framing.ErrLengthOverflow`, so it
  is no longer mistaken for `framing.ErrFrameTooLarge`. It means a payload length
  does not fit in the length header; `ErrFrameTooLarge` means a frame exceeds the
  maximum size.
- Breaking: `mux.ErrTooManyInFlight` was renamed to `mux.ErrNoFreeTag`. It is
  only returned when a tag pool has no free tag, which the old name hid behind
  the unrelated limit of requests in flight.
- The message of `mux.ErrBroken` now says "channel" instead of "connection",
  since a channel is not always a connection.
- Breaking: in `transport/tcp`, `ErrNoCertificate` was renamed to
  `ErrNoServerCertificate`, `ErrNoValidCerts` to `ErrNoValidCertificates` and
  `ErrMultipleClientCerts` to `ErrMultipleClientCertificates`.
- Breaking: `channel.ErrNoDeadline` was removed. The deadline methods of
  `channel.Traced` now return `os.ErrNoDeadline`, like `ondari.Single` does.
- The messages of `ondari.ErrIdle` and `ondari.ErrUnavailable` now say "channel"
  instead of "connection".
- Sentinel errors no longer carry a package prefix in their message, such as
  "mux: " or "tcp: ". Code that adds context wraps them with a prefix where it
  helps, such as the TLS option errors of `transport/tcp`. Code that compares
  messages instead of using `errors.Is` may need updating.

## v0.2.0

This release makes the protocol explicit, adds transports and runnable examples,
and turns every extension point into an interface. It breaks the API of v0.1.0;
see [Migrating from v0.1.0](#migrating-from-v010).

### Protocol

- New `ondari.Protocol`, built with `ondari.NewProtocol(framing, mux)`. It holds
  what both ends must agree on, and the same value is given to the client and the
  server. Both arguments are required: a nil framing or mux makes the call fail.
- `NewClient`, `Connect`, `Serve` and `ServeConn` take the protocol as a required
  argument, followed by the options of each side:

  ```go
  protocol := ondari.NewProtocol(framing.LengthPrefix(framing.Uint16BE), mux.TagPrefix(4))

  client, err := ondari.NewClient(channel, protocol, ondari.WithRequestTimeout(time.Second))
  err = ondari.Serve(ctx, acceptor, handler, protocol, ondari.WithErrorResponder(r))
  ```

- Removed `WithFraming`, `WithMux` and `Options`. There are no implicit defaults
  anymore: `framing.Raw(0)` and `mux.Sequential()` must be asked for.

### Clients

- `Dial` and `Dialer` were replaced by `Connect` and the `Opener` interface
  (`OpenerFunc` for functions). `ErrNeedsDialer` is now `ErrNeedsOpener`.
- `Client.Do` was renamed to `Client.Send`, and the `Doer` interface to `Sender`,
  in `ondari` and in `codec`.

### Servers

- New `Single(opener)`, an acceptor that serves a channel that can only be open
  once, such as a serial port, reopening it whenever it closes.
- New `WithMaxChannels(n)`, which limits how many channels `Serve` serves at once.
- New `ErrAcceptorClosed`.

### Interfaces

Every extension point is now an interface with a single method, paired with a
function type, as `http.Handler` is paired with `http.HandlerFunc`:

| Interface | Function type |
|-----------|---------------|
| `ondari.Backoff` | `ondari.BackoffFunc` |
| `ondari.ErrorResponder` | `ondari.ErrorResponderFunc` |
| `ondari.Middleware` | `ondari.MiddlewareFunc` |
| `ondari.Opener` | `ondari.OpenerFunc` |
| `mux.Handler` (`ondari.Handler`) | `mux.HandlerFunc` (`ondari.HandlerFunc`) |
| `mux.TagPoolFactory` | `mux.TagPoolFactoryFunc` |
| `framing.Factory` | `framing.FactoryFunc` |
| `framing.Observer` | `framing.ObserverFunc` |
| `channel.Tracer` | `channel.TracerFunc` |

### Mux

Correlation ids are now called tags:

| v0.1.0 | v0.2.0 |
|--------|--------|
| `mux.IDPrefix` | `mux.TagPrefix` |
| `mux.IDPrefixRandom` | `mux.TagPrefixRandom` |
| `mux.IDFactory`, `mux.IDs` | `mux.TagPoolFactory`, `mux.TagPool` |
| `mux.SequentialIDs` | `mux.SequentialTags` |
| `mux.RandomIDs` | `mux.RandomTags` |
| `mux.ErrIDInUse` | `mux.ErrTagInUse` |

### Transports

- The `tcp` package moved to `github.com/mniak/ondari/transport/tcp`.
- Every transport has the same shape: `Dial(ctx, address, protocol, opts...)`
  returns a client, `Serve(ctx, address, handler, protocol, opts...)` serves, and
  the dialer implements `ondari.Opener`. The options of the transport are given in
  the same call as the options of the client or server:

  ```go
  client, err := tcp.Dial(ctx, "server.example:1500", protocol,
      ondari.WithReconnect(nil),
      tcp.WithTLS(tcp.TrustFiles("ca.pem")),
  )
  ```

- `tcp`: `Dial` now returns an `*ondari.Client`; the connection is opened with
  `tcp.NewDialer(address, opts...).Dial(ctx)`. New `DialTLS`, `Serve` and
  `ServeTLS`.
- New `transport/unix`: Unix domain sockets.
- New `transport/stdio`: a subprocess spoken to through its stdin and stdout, or
  this process serving on its own.
- New module `github.com/mniak/ondari/transport/serial`: serial ports, through
  `go.bug.st/serial`.
- New module `github.com/mniak/ondari/transport/websocket`: WebSocket, through
  `github.com/coder/websocket`, with an `http.Handler` to mount next to other
  routes.
- The `ondari` module itself still has no dependencies. Packages that define their
  own options embed `ondari.ClientExtension` or `ondari.ServeExtension` and pick
  them out with `ondari.SplitClientOptions` and `ondari.SplitServeOptions`.

### Examples

New [examples](examples) directory with runnable programs: TCP, mutual TLS,
concurrent tagged requests, a line-based text protocol, typed codecs,
middleware, reconnection, a protocol-translating proxy, tracing, Unix sockets and
subprocesses. The serial and websocket modules carry their own examples.

### Migrating from v0.1.0

| v0.1.0 | v0.2.0 |
|--------|--------|
| `ondari.Options(ondari.WithFraming(f), ondari.WithMux(m))` | `ondari.NewProtocol(f, m)` |
| `ondari.NewClient(ch, protocol)` | `ondari.NewClient(ch, protocol)`, with protocol an `ondari.Protocol` |
| `ondari.Dial(ctx, dialer, opts...)` | `ondari.Connect(ctx, opener, protocol, opts...)` |
| `client.Do(ctx, req)` | `client.Send(ctx, req)` |
| `github.com/mniak/ondari/tcp` | `github.com/mniak/ondari/transport/tcp` |
| `tcp.Dial(ctx, addr, opts...)` (a `net.Conn`) | `tcp.NewDialer(addr, opts...).Dial(ctx)` |
| `tcp.Dialer(addr, opts...)` | `tcp.NewDialer(addr, opts...)` |
| `ondari.Backoff(func...)`, `ondari.Middleware(func...)` | `ondari.BackoffFunc(...)`, `ondari.MiddlewareFunc(...)` |
| `mux.IDPrefix(n)` | `mux.TagPrefix(n)` |
