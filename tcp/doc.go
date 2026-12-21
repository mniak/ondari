// Package tcp opens channels over TCP, with or without TLS.
//
// [Dial] returns a net.Conn ready for ondari.NewClient, [NewDialer] returns
// a [Dialer] that implements ondari.Dialer for ondari.Dial, and [Listen] returns a
// [Listener] ready for ondari.Serve:
//
//	conn, err := tcp.Dial(ctx, "server.example:1500", tcp.WithTLS())
//	client, err := ondari.NewClient(conn, protocol)
//
//	ln, err := tcp.Listen(ctx, ":1500",
//		tcp.WithServerTLS(tcp.CertificateFiles("server.pem", "server.key")),
//	)
//	err = ondari.Serve(ctx, ln, handler, protocol)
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
// [Dial] gives up after [DefaultTimeout] (10 seconds) to connect and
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
// activity, with the errors of every invalid option joined. The sentinel
// errors, such as [ErrConflictingTrust] and [ErrNoCertificate], can be
// tested with [errors.Is]. Network and handshake errors are those of the
// net and crypto/tls packages.
//
// # Concurrency
//
// [Dial] and the function returned by [Dialer] may be called from any
// number of goroutines. A [Listener] is safe for concurrent use, and its
// Close unblocks a pending Accept. Connections are net.Conn values, which
// allow Read and Write at the same time and are unblocked by Close.
package tcp
