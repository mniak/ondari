// Package codec converts application values to the payloads exchanged by
// ondari and back.
//
// A [Codec] encodes values of one type into bytes and decodes them back.
// The package provides [Bytes], [String], [Binary] for types implementing
// [encoding.BinaryMarshaler] and [encoding.BinaryUnmarshaler], and [Func]
// to build a codec from two functions.
//
// # Clients and handlers
//
// [NewClient] wraps anything with a Send method of payloads, such as
// *ondari.Client, into a [Client] of typed requests and responses.
// [Handler] does the reverse on the server side, turning a typed function
// into a handler of payloads for ondari.Serve:
//
//	typed := codec.NewClient(client, codec.Binary[Request](), codec.Binary[Response]())
//	handler := codec.Handler(codec.Binary[Request](), codec.Binary[Response](), serveRequest)
//
// # Errors
//
// Encoding and decoding errors are wrapped with a message saying which
// step failed, such as "codec: marshal request", and keep the original
// error for [errors.Is] and [errors.As]. Errors from the underlying Send
// method and from the handler function are returned unchanged, so
// ondari.ErrNotSent and ondari.ErrNoResponse can still be tested. A request
// that fails to encode is never sent.
//
// # Concurrency
//
// Codecs are plain values shared by every request and channel they are
// used with. The built-in codecs are safe for concurrent use; codecs of the
// application that keep state must be too. A [Client] and a handler are
// safe for concurrent use when their codecs and the underlying functions
// are.
package codec
