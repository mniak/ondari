// Package tcp opens channels over TCP, with or without TLS.
//
// [Dial] and [DialTLS] connect and return an ondari client, and [Serve] and
// [ServeTLS] listen and serve with ondari.Serve:
//
//	client, err := tcp.Dial(ctx, "server.example:1500", protocol)
//	client, err := tcp.DialTLS(ctx, "server.example:1500", protocol, tcp.TrustFiles("ca.pem"))
//
//	err := tcp.Serve(ctx, ":1500", handler, protocol)
//	err := tcp.ServeTLS(ctx, ":1500", handler, protocol,
//		tcp.CertificateFiles("server.pem", "server.key"),
//	)
//
// protocol is an ondari.Protocol, the same on both sides. The options that
// follow it mix the options of the client or server, such as
// ondari.WithReconnect, with the options of this package, which configure
// TCP and TLS:
//
//	client, err := tcp.Dial(ctx, "server.example:1500", protocol,
//		ondari.WithReconnect(nil),
//		tcp.WithTLS(tcp.TrustFiles("ca.pem")),
//	)
//
// The pieces are also available on their own: [NewDialer] returns a [Dialer]
// that implements ondari.Opener and opens plain connections, and [Listen]
// returns a [Listener] that implements ondari.Acceptor:
//
//	conn, err := tcp.NewDialer("server.example:1500", tcp.WithTLS()).Dial(ctx)
//	ln, err := tcp.Listen(ctx, ":1500", tcp.WithServerTLS(tcp.CertificateFiles("server.pem", "server.key")))
//
// # TLS
//
// [WithTLS] enables TLS on the client. By default the server is verified
// against the system roots and the host of the address. [TrustPEM],
// [TrustFiles] and [TrustPool] replace the system roots, [ServerName]
// changes the name checked, [SkipVerify] disables verification, and
// [ClientCertificate] and its variants present a client certificate.
// [InspectServerCertificate] reports every certificate check as a
// [CertificateCheck], which can be logged to learn why a certificate is
// rejected.
//
// [WithServerTLS] enables TLS on the listener. It needs a server
// certificate from [Certificate], [CertificatePEM] or [CertificateFiles].
// [ClientCAsPEM] and [ClientCAsFiles] verify client certificates when
// presented, and [RequireClientCert] demands them.
//
// Both sides accept TLS 1.2 and later by default; [MinVersion] and
// [ServerMinVersion] raise the minimum.
//
// # Timeouts
//
// Dialing gives up after [DefaultTimeout] (10 seconds) to connect and
// finish the TLS handshake. [WithTimeout] changes it, and WithTimeout(0)
// leaves only the context.
//
// With TLS, each connection accepted by a [Listener] must finish its
// handshake within [DefaultTimeout]; [WithHandshakeTimeout] changes it and
// 0 disables it. The handshake runs on the first read or write of the
// connection, so a slow client never holds back Accept.
//
// # Errors
//
// Invalid TLS options make [Dial] and [Listen] fail before any network
// activity, with the errors of every invalid option joined. All of them match
// [ErrInvalidTLSConfig], which tells them apart from network errors, and the
// more specific sentinel errors, such as [ErrNoValidCertificates] and
// [ErrNoServerCertificate], can be tested with [errors.Is] too. Network and
// handshake errors are those of the net and crypto/tls packages.
//
// # Concurrency
//
// [Dial] and the function returned by [Dialer] may be called from any
// number of goroutines. A [Listener] is safe for concurrent use, and its
// Close unblocks a pending Accept. Connections are net.Conn values, which
// allow Read and Write at the same time and are unblocked by Close.
package tcp
