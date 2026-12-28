# ondari

Building blocks for request/response protocols over any byte channel. A protocol
is assembled from independent pieces, and an application picks one of each:

| Layer   | Package   | Decides                                             |
|---------|-----------|-----------------------------------------------------|
| Channel | any `io.ReadWriteCloser` | where the bytes travel               |
| Framing | `framing` | where each message starts and ends on the channel   |
| Mux     | `mux`     | which response belongs to which request             |
| Codec   | `codec`   | how application values become bytes and back        |

The core packages have no networking. Channels are opened by the application and
handed over as `io.ReadWriteCloser`. The packages under `transport/` open them
over TCP (with or without TLS), Unix sockets, subprocess stdio, serial ports and
WebSocket, and the `channel` package offers in-memory channels and tracing.

Changes between versions, and how to migrate, are in [CHANGELOG.md](CHANGELOG.md).
Runnable programs are in [examples](examples).

## Assembling a protocol

```go
protocol := ondari.NewProtocol(framing.LengthPrefix(framing.Uint16BE), mux.TagPrefix(4))

client, err := ondari.NewClient(channel, protocol)
response, err := client.Send(ctx, request)

err = ondari.ServeConn(ctx, channel, handler, protocol)
err = ondari.Serve(ctx, acceptor, handler, protocol)
```

A `Protocol` holds what both sides must agree on, the framing and the mux, and
the same value is given to both. Both are required: `framing.Raw` and
`mux.Sequential` exist, but only when asked for. Everything that is the local
policy of one side, such as timeouts, reconnection, logging or middleware, is
given as options after the protocol, in the same call.

Typed messages go through a codec:

```go
typed := codec.NewClient(client, codec.Binary[Request](), codec.Binary[Response]())
handler := codec.Handler(codec.Binary[Request](), codec.Binary[Response](), serveRequest)
```

## Interfaces and functions

Every extension point is an interface with a single method, and each one has a
function type that implements it, the same way `http.Handler` has
`http.HandlerFunc`. A type with state implements the interface; a quick
implementation is just a converted function:

| Interface | Method | Function type |
|-----------|--------|---------------|
| `ondari.Handler` (`mux.Handler`) | `Handle(ctx, request) ([]byte, error)` | `HandlerFunc` |
| `ondari.Middleware` | `Wrap(next Handler) Handler` | `MiddlewareFunc` |
| `ondari.ErrorResponder` | `RespondError(ctx, request, err) []byte` | `ErrorResponderFunc` |
| `ondari.Opener` | `Open(ctx) (io.ReadWriteCloser, error)` | `OpenerFunc` |
| `ondari.Backoff` | `Delay(failures int) time.Duration` | `BackoffFunc` |
| `framing.Factory` | `NewFramer(rw io.ReadWriter) Framer` | `FactoryFunc` |
| `framing.Observer` | `Observe(dir, frame)` | `ObserverFunc` |
| `mux.TagPoolFactory` | `NewPool() TagPool` | `TagPoolFactoryFunc` |
| `channel.Tracer` | `Trace(event)` | `TracerFunc` |

```go
handler := ondari.HandlerFunc(func(ctx context.Context, request []byte) ([]byte, error) {
    return bytes.ToUpper(request), nil
})
```

Options are created by the `With...` functions. Other packages, such as the
transports, define their own by embedding `ondari.ClientExtension` or
`ondari.ServeExtension`, so they can be passed in the same call as the options of
`ondari`; `ondari.SplitClientOptions` and `ondari.SplitServeOptions` pick them out.

## How the layers stack

Every layer wraps what the layer above produced and unwraps the same thing on the
way back, like an onion:

```
application   hello
mux           00 00 00 01 hello          the mux adds its tag
framing       < 00 00 00 01 hello >      the framing adds the message boundaries
channel       < 00 00 00 01 hello >
```

The framing is always the outermost layer, because it is the only one that knows
where a message ends. Each layer only sees the interfaces of the others, never
their options, so keeping the layers consistent is up to whoever assembles the
protocol.

### Tag outside the delimiters

Some protocols put the mux tag before the delimiters:

```
00 00 00 01 < hello >
```

This is still a framing decision. `framing.Prefixed` reads a fixed number of bytes
and then delegates to another framing:

```go
ondari.NewProtocol(
    framing.Prefixed(4, framing.Enclosed(framing.Byte('<'), framing.Byte('>'))),
    mux.TagPrefix(4),
)
```

The mux still sees `00 00 00 01 hello` and needs no change. The prefix size must
match the tag size; the pieces do not check each other. As a bonus, a tag is never
mistaken for a delimiter, since it is outside them.

## Framing

| Piece | Wire format |
|-------|-------------|
| `LengthPrefix(Uint8)`, `LengthPrefix(Uint16BE)`, `LengthPrefix(Uint16LE)` | length header, then the payload |
| `LengthPrefix(h)` | any `Header` the application implements (wider, ASCII, ...) |
| `Enclosed(start, end, ...)` | `start payload end`; anything before `start` is discarded |
| `Terminated(end, ...)` | `payload end`; everything up to `end` is the message |
| `Fixed(n)` | exactly `n` bytes |
| `Raw(bufferSize)` | whatever a single read returned |
| `Prefixed(n, inner)` | `n` bytes, then a frame of `inner` |
| `Observe(f, observers...)` | `f`, reporting every frame read or written |

Delimiters are byte sequences built with `framing.Byte(0x02)`, `framing.Rune('«')`
(UTF-8 encoded) or `framing.String("-----BEGIN-----\n")`.

`Enclosed` and `Terminated` accept:

- `KeepDelimiters()`: frames read include the delimiters, and frames written must
  already include them. A frame is then byte for byte what travels on the channel.
- `WithEscaping(e)`: how a payload containing the end delimiter is handled. The
  default, `framing.Reject`, refuses it with `ErrRejected`. Applications can plug
  their own `Escaping`, such as an escape byte before reserved bytes. An `Escaping`
  reads the body through a `framing.BodyReader`, which enforces the maximum size.
- `MaxSize(n)` and `NoMaxSize()`: the largest body accepted, counted as the bytes
  between the delimiters on the wire, after escaping. It defaults to
  `framing.DefaultMaxSize` (64 KiB). Writing a larger frame is refused with
  `ErrRejected`; reading one fails with `ErrFrameTooLarge` and makes the channel
  unusable, since the rest of that frame is still on the wire. Bytes skipped
  before a start delimiter do not count, and are never kept in memory.

A frame refused before anything is written fails with `framing.ErrRejected` and
leaves the channel usable.

Framings that buffer reads must obtain their reader with `framing.BufferedReader`
so that `Prefixed` and similar compositions share one buffer instead of losing the
bytes read ahead.

## Mux

The tagged strategies attach a tag to every message: the correlation id that
ties a response to its request.

| Piece | In flight | Response matched by | Other side must |
|-------|-----------|---------------------|-----------------|
| `Sequential()` | one; callers queue in arrival order | being the only request | nothing |
| `Pipelined(window)` | up to `window` (0 = unbounded) | order | answer in the order it received |
| `TagPrefix(n)` | unbounded | an `n`-byte counter prefixed to the payload | return the tag |
| `TagPrefixRandom(n)` | unbounded | a random `n`-byte prefix | return the tag |
| `Tagged(tagger, pools)` | unbounded | any combination of `Tagger` and `TagPool` | return the tag |

`Tagged` splits two concerns:

- A `Tagger` decides where the tag goes in a message (`Wrap` and `Unwrap`).
  `mux.Prefix(n)` puts it in front.
- A `TagPool` hands out tags and decides when a tag can be used again. A
  `TagPoolFactory` creates one pool per channel. Its lifecycle is `Acquire`, then
  either `Release` (answered, or never sent) or `Abandon` (the caller gave up and a
  late response may still arrive; a `Release` follows if it does).

`TagPrefix(n)` is `Tagged(Prefix(n), SequentialTags(n))` and `TagPrefixRandom(n)` is
`Tagged(Prefix(n), RandomTags(n))`. The built-in tag pools treat abandoned tags
differently:

| Tag pool factory | An abandoned tag can be used again |
|-----------|-----------------------------------|
| `SequentialTags(n)` | at once; the counter only reaches it again after going all the way around |
| `RandomTags(n)` | only after its late response arrives, since a random draw could repeat it at any time |
| `Quarantine(pools, d)` | after `d`, or earlier when its late response arrives; wraps any tag pool factory |

Tag pools are called from several goroutines and must be safe for concurrent use.

When a request gives up on its context:

- If it was still waiting for its turn to be written, nothing was sent and the
  channel is untouched, with every strategy. The error matches `ErrChannelBusy` and
  `ErrNotSent`.
- If it was written, or writing it had started, `Sequential` discards the channel,
  since a late response would reach the next caller. `Pipelined` and the tagged
  strategies keep the channel and drop the late response.

`Client.Err` reports when the channel became unusable.

## Combinations to avoid

These combinations assemble without error but cannot work. Avoiding them is the
responsibility of whoever assembles the protocol.

- **`KeepDelimiters` with `TagPrefix`, `TagPrefixRandom` or `Tagged`.** The mux
  expects the frame to begin with its tag, but the frame begins with the start
  delimiter. Writes are refused because the mux output carries no delimiters, and
  reads hand the delimiter to the mux as part of the tag. Use `KeepDelimiters` with
  `Sequential` or `Pipelined`, where the application itself writes and reads the
  delimiters.
- **`Raw` with any mux that keeps several requests in flight.** Two messages can
  arrive in a single read and become one frame. Use `Raw` with `Sequential`.
- **`Fixed(n)` with a tagged mux.** The tag is part of the frame, so the payload must
  be exactly `n` minus the tag size.
- **Binary tags inside delimiters with `framing.Reject`.** A request whose tag
  contains the end delimiter is refused. Use text tags (a `Tagger` and `TagPool` of your
  own), an `Escaping`, or move the tag out with `Prefixed`.
- **Escaping by repeating the end delimiter** (`]]` meaning `]`). It can be
  written as an `Escaping`, but the end of a frame is only known when the next
  byte arrives, so a response waits until the following message.

## Failed requests

Every error from `Client.Send` says whether the request may have reached the peer:

| Error | Meaning | Safe to send again |
|-------|---------|--------------------|
| `ondari.ErrNotSent` | nothing was written: the client was closed or broken, the context ended first, the framing rejected the request, no tag was free, or no connection could be made | yes |
| `ondari.ErrNoResponse` | the request was written, or writing it started, and no response came: the context ended, or the channel broke | only if the operation is idempotent |

```go
response, err := client.Send(ctx, request)
switch {
case errors.Is(err, ondari.ErrNotSent):
    // the peer never saw it
case errors.Is(err, ondari.ErrNoResponse):
    // the peer may have acted on it
}
```

The original cause is kept: `errors.Is(err, context.DeadlineExceeded)` and
`errors.Is(err, framing.ErrRejected)` still work.

A request whose context ended while it waited for its turn, because the channel
was busy with other requests of the same client, also matches
`ondari.ErrChannelBusy`. It says nothing about the peer. With `Sequential`, that is
a request that never got the channel because another one was still in flight:

```go
if errors.Is(err, ondari.ErrChannelBusy) {
    // the channel was busy the whole time; nothing was sent
}
```

The same errors are `mux.ErrNotSent`, `mux.ErrNoResponse` and `mux.ErrChannelBusy`
below `ondari`, and `mux.NotSent` and `mux.NoResponse` classify errors of custom
strategies.

## Reconnecting

A client built with `NewClient` lives as long as its channel. To reconnect, give
the client a way to open channels and ask for it explicitly:

```go
client, err := ondari.Connect(ctx, tcp.NewDialer("server.example:1500"), protocol,
    ondari.WithReconnect(ondari.ExponentialBackoff(100*time.Millisecond, 10*time.Second)),
)
```

Over TCP, `tcp.Dial` does the same in one call:

```go
client, err := tcp.Dial(ctx, "server.example:1500", protocol, ondari.WithReconnect(backoff))
```

- `Connect` opens the first channel right away and fails if it cannot.
- Without `WithReconnect`, a client from `Connect` behaves like one from `NewClient`.
- With it, a broken channel is replaced on the next request. Only one Open runs at
  a time; concurrent requests wait for it.
- After a failed Open, requests fail with `ErrUnavailable` (also `ErrNotSent`)
  until the backoff ends. `nil` opens again on every request.
- A request that failed with `ErrNotSent` because the channel had broken is sent
  once on the new channel. A request that may have been sent is never repeated:
  its `ErrNoResponse` reaches the caller.
- With `Sequential` and `Pipelined`, a broken channel may only show when the next
  request is written, so that request fails with `ErrNoResponse` and the one after
  it reconnects. With tagged muxes the read loop notices first.
- `WithReconnect` on `NewClient` fails with `ErrNeedsOpener`.

An `ondari.Opener` has an `Open(ctx) (io.ReadWriteCloser, error)` method;
`*tcp.Dialer` and `*channel.Listener` both implement it, and `ondari.OpenerFunc`
turns a function into one.

## Opening and accepting channels

Two kinds of values produce channels, whatever the medium:

| Type | Method | Gives | Examples |
|------|--------|-------|----------|
| `Opener` | `Open(ctx)` | one new channel now, or an error | `*tcp.Dialer`, `*unix.Dialer`, `*serial.Port`, `*stdio.Command`, `*channel.Listener` |
| `Acceptor` | `Accept()`, `Close()` | the channels that arrive, one per call | `*tcp.Listener`, `*unix.Listener`, `*channel.Listener`, `Single(opener)` |

An opener never waits for the channel to become available and never retries: it
opens or fails. Who calls it again, and when, is up to ondari.

Which side sends requests is a separate choice:

| | Channel at hand | From an `Opener` | From an `Acceptor` |
|---|---|---|---|
| Client | `NewClient(ch)` | `Connect(ctx, opener)` | — |
| Server | `ServeConn(ctx, ch, h)` | `Serve(ctx, Single(opener), h)` | `Serve(ctx, acceptor, h)` |

`Serve` always loops the same way: it calls `Accept` and serves each channel in its
own goroutine. The acceptor sets the pace. A TCP listener returns every new
connection, so many run at once. `Single(opener)` hands over one channel at a time:
its `Accept` waits until the previous channel is closed, then calls `Open`. When
`Open` fails, the error is temporary, so `Serve` waits and tries again until the
device comes back:

```go
port := ondari.OpenerFunc(func(context.Context) (io.ReadWriteCloser, error) {
    return serial.Open("/dev/ttyUSB0", &serial.Mode{BaudRate: 9600})
})

client, err := ondari.Connect(ctx, port, protocol, ondari.WithReconnect(backoff))

err = ondari.Serve(ctx, ondari.Single(port), handler, protocol,
    ondari.WithIdleTimeout(30*time.Second))
```

Media that fail silently, such as a serial line with no cable, never report an
error; `WithIdleTimeout` closes the idle channel so `Single` opens it again.

`WithMaxChannels(n)` limits how many channels `Serve` keeps open, with any
acceptor: once `n` are open it stops calling `Accept` until one closes.

## Idle timeout

`WithIdleTimeout(d)` closes a channel that had no request in flight for `d`. It is
off by default.

- On a client, the clock starts with the connection and stops while any request
  is in flight, so a slow response is never cut. Afterwards, requests fail with
  `ErrIdle` (also `ErrNotSent`); with `WithReconnect`, the next request opens a
  new channel without waiting for the backoff.
- On a server, it applies to each channel on its own, from the moment it is
  served and between handler calls. `ServeConn` returns `ErrIdle`.

## Middleware and forwarding

A `Middleware` wraps a `Handler`. The same middleware works on both sides, because a
client is wrapped like a handler:

```go
ondari.WithMiddleware(
    ondari.Log(logger, slog.LevelDebug),
    ondari.Timeout(2*time.Second),
)
```

The first middleware is the outermost. On a server, middleware runs inside the
panic recovery and before `WithErrorResponder`, so it sees handler errors; on a
client, it runs outside `WithRequestTimeout`. `Chain(handler, middleware...)`
applies them by hand. `Log` records sizes, duration and errors, never contents.

`Forward(sender)` turns anything with a `Send` method, such as a `*Client`, into a
handler. A proxy is a server whose handler forwards to a client, and the two sides
need not speak the same protocol:

```go
upstream, err := ondari.Connect(ctx, tcp.NewDialer(backend), backendProtocol, ondari.WithReconnect(nil))
err = ondari.Serve(ctx, listener, ondari.Forward(upstream), frontProtocol,
    ondari.WithErrorResponder(failureResponse),
)
```

Many front channels share the one upstream client; with a tagged mux their
requests travel concurrently. Cancellation of a front request cancels its upstream
request.

## Channels

The `channel` package holds utilities that work with any channel:

| Function | Gives |
|----------|-------|
| `Pipe()` | two connected in-memory ends, with read deadlines, so cancellation works as on a socket |
| `Listen()` | an in-memory `*Listener`: an `Acceptor` for `Serve`, and an `Opener` for `Connect` |
| `Trace(rw, tracer)` | a channel that reports every read, write and close to a `Tracer`, keeping the deadlines of `rw` |
| `TraceTo(w)` | a `Tracer` that writes each event as hex and quoted text |
| `TraceToLogger(logger, level)` | a `Tracer` that logs each event; `channel.Event` is a `slog.LogValuer` |

Tracing sees the raw bytes, before any framing, which helps when frames never
form. Observers (below) see whole frames instead.

## TCP and TLS

The `tcp` package depends on `ondari`, never the other way around. `tcp.Dial`
and `tcp.DialTLS` return a client, and `tcp.Serve` and `tcp.ServeTLS` listen and
serve:

```go
client, err := tcp.Dial(ctx, "server.example:1500", protocol)

client, err := tcp.DialTLS(ctx, "server.example:1500", protocol,
    tcp.TrustPEM(chainPEM),
    tcp.ServerName("backend.internal"),
    tcp.ClientCertificateFiles("client.pem", "client.key"),
)

err = tcp.Serve(ctx, ":1500", handler, protocol)
err = tcp.ServeTLS(ctx, ":1500", handler, protocol,
    tcp.CertificateFiles("server.pem", "server.key"),
)
```

The options after the protocol mix the options of the client or server, such as
`ondari.WithReconnect`, which makes `tcp.Dial` reconnect, with the options of TCP:
`tcp.WithTimeout` and `tcp.WithTLS` for `Dial`, `tcp.WithServerTLS` and
`tcp.WithHandshakeTimeout` for `Serve`:

```go
client, err := tcp.Dial(ctx, "server.example:1500", protocol,
    ondari.WithReconnect(nil),
    tcp.WithTLS(tcp.TrustFiles("ca.pem")),
    tcp.WithTimeout(5*time.Second),
)
```

The pieces work on their own too. `tcp.NewDialer` returns an `ondari.Opener`
and `tcp.Listen` an `ondari.Acceptor`:

```go
client, err := ondari.Connect(ctx, tcp.NewDialer("server.example:1500", tcp.WithTLS()), protocol)

ln, err := tcp.Listen(ctx, ":1500",
    tcp.WithServerTLS(
        tcp.CertificateFiles("server.pem", "server.key"),
        tcp.ClientCAsFiles("clients-ca.pem"),
        tcp.RequireClientCert(),
    ),
)
err = ondari.Serve(ctx, ln, handler, protocol)
```

Client TLS options:

| Option | Effect |
|--------|--------|
| none | the server is verified against the system roots and the host of the address |
| `TrustPEM`, `TrustFiles`, `TrustPool` | verify the server against these certificates instead; several sources add up. Any certificate in them is trusted, whether a root or an intermediate. |
| `ServerName(name)` | verify the certificate against `name` and send it as SNI, for when the address differs from the name in the certificate, such as behind a proxy |
| `SkipVerify()` | accept any server certificate, even when a trust chain is given; with `InspectServerCertificate`, the chain is still checked and reported |
| `ClientCertificate`, `ClientCertificatePEM`, `ClientCertificateFiles` | present a client certificate (mTLS) |
| `InspectServerCertificate(fn)` | call `fn` with the certificates the server presented, the name they were checked against and the verification error, on every handshake |
| `MinVersion(v)` | lowest TLS version accepted; TLS 1.2 by default |

`tcp.NewDialer(address, options...)` returns a `*tcp.Dialer`, which implements `ondari.Opener`.

Server TLS options are `Certificate`, `CertificatePEM` and `CertificateFiles` for
the server identity, `ClientCAsPEM` and `ClientCAsFiles` to verify client
certificates when presented, `RequireClientCert` to demand them, and
`ServerMinVersion`.

To learn why a server certificate is rejected, inspect it and log it on failure.
A `tcp.CertificateCheck` logs every certificate of the chain with its subject,
issuer, names, addresses, validity, serial, key usages and fingerprint:

```go
tcp.InspectServerCertificate(func(check tcp.CertificateCheck) {
    if check.Err != nil {
        logger.Error("server certificate rejected", "check", check)
    }
})
```

With an inspector, the package verifies the certificate itself, with the same
rules as the standard handshake, because the standard handshake gives up before
any hook runs when verification fails.

Invalid TLS options fail before anything is dialed or listened on, and every such
error matches `tcp.ErrInvalidTLSConfig`, so a broken configuration can be told apart
from an unreachable server.

Timeouts are on by default:

- `tcp.Dial` gives up after `tcp.DefaultTimeout` (10 seconds) to connect and finish
  the TLS handshake. `WithTimeout(d)` changes it; `WithTimeout(0)` leaves only the
  context.
- With TLS, each accepted connection must finish its handshake within
  `tcp.DefaultTimeout`; `WithHandshakeTimeout(d)` changes it and `0` disables it.
  The handshake runs on the first read or write of the channel, so a slow client
  never holds back `Accept`.

## Other transports

Every transport lives under `transport/` and follows the shape of `tcp`: a
`Dial` that returns a client, a `Serve`, and an `ondari.Opener` (plus an
`ondari.Acceptor` where it makes sense) for use on their own.

| Package | Channel | Module |
|---------|---------|--------|
| `transport/tcp` | TCP, with or without TLS | `github.com/mniak/ondari` |
| `transport/unix` | Unix domain sockets | `github.com/mniak/ondari` |
| `transport/stdio` | the stdin and stdout of a subprocess, or of this process | `github.com/mniak/ondari` |
| `transport/serial` | serial ports, through `go.bug.st/serial` | `github.com/mniak/ondari/transport/serial` |
| `transport/websocket` | WebSocket, through `github.com/coder/websocket` | `github.com/mniak/ondari/transport/websocket` |

```go
client, err := unix.Dial(ctx, "/run/app.sock", protocol)
client, err := stdio.Dial(ctx, stdio.NewCommand("./worker"), protocol)
err = stdio.Serve(ctx, handler, protocol)

client, err := serial.Dial(ctx, "/dev/ttyUSB0", protocol, serial.Baud(115200))
err = serial.Serve(ctx, "/dev/ttyUSB0", handler, protocol)

client, err := websocket.Dial(ctx, "wss://server.example/rpc", protocol)
http.Handle("/rpc", websocket.Handler(handler, protocol))
```

The transports that need third-party code are separate modules, so the
`ondari` module itself depends on nothing. Install them on their own:

```sh
go get github.com/mniak/ondari/transport/serial
go get github.com/mniak/ondari/transport/websocket
```

## Examples

The [examples](examples) directory holds runnable programs for each feature:

```sh
go run ./examples/echo-tcp
```

## REPL

[ondari-repl](cmd/ondari-repl) connects to a server, sends every typed line as
a request and shows the response, with line editing and history:

```sh
go install github.com/mniak/ondari/cmd/ondari-repl@latest
ondari-repl --target tcp:127.0.0.1:1500 --framing lp2be
ondari-repl --target 'exec:./worker --quiet' --framing 'enclosed:\x02,\x03' --hex
```

Length prefixes require an explicit byte order: `lp2be` uses a 2-byte
big-endian length, and `lp2le` uses a 2-byte little-endian length. For a payload
of 3 bytes, their headers are `00 03` and `03 00`, respectively. `lp1` uses a
single byte, so byte order does not apply. The ambiguous name `lp2` is rejected;
replace it with `lp2be` to keep its previous behavior.

`ondari-repl --help` lists the targets, framings and options.

## Developing

The tasks of the repository are [mage](https://magefile.org) targets, which run
the same on every platform. Install mage with
`go install github.com/magefile/mage@latest`, then list the targets with
`mage -l`.

The separate modules require a published version of `ondari`. To work on them
together with the code of this repository, create a Go workspace, which is
local and ignored by git:

```sh
mage work
```

The workspace includes `magefiles`, the module of the targets, without which
mage cannot build them while a workspace is in use. To add it to an existing
workspace, run `go work use ./magefiles`.

Each of these targets runs in every module:

| Target | Runs |
|--------|------|
| `mage test` | the tests |
| `mage race` | the tests with the race detector |
| `mage vet` | `go vet` |
| `mage cover` | the tests with coverage, writing profiles and HTML reports to `coverage/` |
| `mage fuzz` | every fuzz test for `FUZZTIME` each (10s by default) |
| `mage tidy` | `go mod tidy` outside the workspace, as users build the module |

To test a module as its users get it, turn the workspace off:
`GOWORK=off go test ./...`.

### Releasing

Every module is released with the same version, on the same commit:

```sh
mage release v1.2.3
```

It requires a clean `main` and an `## Unreleased` section in the changelog, and
runs the tests. Then it renames that section to the version, updates the modules
that require other modules of the repository to require the new version, commits
everything as `Release v1.2.3` and creates the tags `v1.2.3`,
`transport/serial/v1.2.3`, `transport/websocket/v1.2.3` and
`cmd/ondari-repl/v1.2.3`. The `go.sum` lines of the new versions are computed
locally, before anything is published. Nothing is pushed: the command to push
is printed at the end. If something fails, the command to undo the release
commit is printed instead.

## Logging

Nothing is logged unless a logger is given: the default discards everything, and
the package never writes to the global `slog` logger, the `log` package, standard
output or standard error. Each client, server or channel takes its own logger:

```go
client, err := ondari.NewClient(channel, protocol, ondari.WithLogger(logger))
err = ondari.Serve(ctx, acceptor, handler, protocol, ondari.WithLogger(serverLogger))
```

Below `ondari`, a `mux.Link` carries the logger for one channel.

## Observing traffic

`ondari.WithObserver(framing.Dump(os.Stderr))` prints every frame in hex, in both
directions, on either side. Observers see whole frames, tags included.

## Concurrency

Everything the package provides is safe for concurrent use:

- `Client.Send`, `Client.Err` and `Client.Close` can be called from any number of
  goroutines, and `Close` can run while requests are in flight.
- Built-in framers accept concurrent `ReadFrame` calls and concurrent `WriteFrame`
  calls; each call reads or writes one whole frame. Reading and writing proceed
  independently of each other.
- Protocols, options, framing factories, mux strategies and codecs are plain values that can
  be shared by any number of channels at once.
- Observers receive their own copy of each frame, and observers of one framer see
  frames in the order they were read or written.

The pieces an application provides must keep these promises:

| Piece | Must |
|-------|------|
| Channel | allow `Read` and `Write` at the same time, and make `Close` unblock a pending `Read` or `Write` instead of waiting for it, as `net.Conn` does. A request is only interrupted by its context if this holds. |
| `Acceptor` | make `Close` unblock a pending `Accept`. |
| `Handler` | be safe for concurrent calls; `Pipelined`, the tagged strategies and `Serve` call it from several goroutines. It should return when its context ends, because shutdown waits for running handlers. |
| `Observer` | be safe for concurrent calls, return quickly and never call the framer it observes; it runs while that framer holds its lock for the direction being observed. |
| `Tagger`, `Header`, `Escaping`, `Codec` | be safe for concurrent calls if they keep state, since one value is shared by every channel it is assembled into. |
| `TagPool` | be safe for concurrent calls; one pool serves every request of its channel. |

Custom framers used through `ondari` only need to allow one `ReadFrame` at the
same time as one `WriteFrame`, since the mux never calls either concurrently with
itself. Custom framers used directly by the application should follow the built-in
ones.

## Security

The peer on the other end of a channel may be hostile. The package defends against
what it can see:

- **Frame injection.** `framing.Reject` refuses any payload that would move a frame
  boundary: payloads that contain the end delimiter, and payloads whose last bytes
  plus the end delimiter would form the delimiter earlier (`a]` before `]]`). Custom
  `Escaping` implementations carry the same duty.
- **Responses reaching the wrong caller.** If the tag of a request that gave up is
  handed out again before its late response arrives, that response reaches the
  newer request. Whether this can happen is a property of the `TagPool`:
  `SequentialTags` only reuses a tag after going around its whole range, which
  takes four billion requests with 4-byte tags but only 256 with 1-byte tags;
  `RandomTags` never reuses an abandoned tag before its response arrives; and
  `Quarantine` holds it for a chosen time. With small tags, prefer `Quarantine` or
  `RandomTags`, especially when one channel carries requests from different
  clients.
- **Handler panics.** A panic in a handler is recovered and handled like an error
  that ends only that channel, or goes to the `ErrorResponder`. The error is
  `ondari.ErrHandlerPanicked`, without the panic value, so replying with the error
  text leaks nothing; the value and stack trace go to the logger.
- **Errors and logs** carry sizes, delimiters and tags, never payload bytes.

Limits are opt-in, and choosing them is up to whoever assembles the protocol:

| Exposure | How to bound it |
|----------|-----------------|
| A peer floods requests and every one starts a handler | `ondari.WithMaxConcurrentHandlers(n)`. Once `n` handlers run, the channel stops being read, so the pressure goes back to the peer instead of into memory. Without it, `TagPrefix` and `Tagged` start one goroutine per request, and `Pipelined` queues up to 1024. |
| A frame that never ends grows without limit | Delimited framings stop at `framing.DefaultMaxSize` unless given `MaxSize(n)` or `NoMaxSize()`. Length prefixes stop at what their header can express; a custom `Header` must bound itself. |
| A peer stays connected and sends nothing, or only bytes before a start delimiter | The package sets no idle timeout. Use channel deadlines, a context per `ServeConn`, or both. |
| Too many channels | `Serve` takes every channel its `Acceptor` hands over; limit them in the `Acceptor`. |
| Requests without responses pile up in `Pipelined` | Give it a window: `mux.Pipelined(n)`. |

Two more points need care:

- `Sequential` and `Pipelined` match responses by position, so they trust the peer to
  answer every request exactly once and in order. When it may not, use a tagged mux.
- `framing.Dump` prints whole frames. Never enable it where frames carry secrets.
