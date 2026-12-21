# Examples

Each directory is a program that runs on its own and prints what happens:

```sh
go run ./examples/echo-tcp
```

| Example | Shows |
|---------|-------|
| [echo-tcp](echo-tcp) | the smallest server and client over TCP; `-serve` and `-connect` run the sides apart |
| [tls-mutual](tls-mutual) | TLS with client certificates, generated in memory, and certificate inspection |
| [length-prefix-tagged](length-prefix-tagged) | many concurrent requests on one connection, answered out of order and matched by tag |
| [delimited-text](delimited-text) | a line-based text protocol with a string codec, also spoken over a raw socket (`nc`) |
| [typed-codec](typed-codec) | Go structs as requests and responses with `codec.Binary` |
| [middleware-logging](middleware-logging) | `Chain`, `Log`, `Timeout`, a custom middleware and an error responder |
| [reconnect](reconnect) | a client that survives a server restart with `WithReconnect` |
| [proxy-forward](proxy-forward) | a proxy translating a text protocol over TCP into a tagged binary protocol over a Unix socket |
| [in-memory-trace](in-memory-trace) | raw bytes with `channel.Trace` and whole frames with an observer |
| [unix-socket](unix-socket) | a server and client over a Unix domain socket |
| [stdio-subprocess](stdio-subprocess) | a worker subprocess spoken to through its stdin and stdout |

The transports with dependencies are separate modules, with their examples
inside them:

| Example | Shows |
|---------|-------|
| [transport/serial/examples/serial-echo](../transport/serial/examples/serial-echo) | serving and calling over a serial port; virtual ports with `socat` work too |
| [transport/websocket/examples/websocket-echo](../transport/websocket/examples/websocket-echo) | a WebSocket endpoint mounted next to plain HTTP routes |

Run those from their module directory:

```sh
cd transport/websocket
go run ./examples/websocket-echo
```
