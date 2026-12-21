package codec

import (
	"context"
	"encoding"
	"fmt"

	"github.com/mniak/ondari/mux"
)

// Codec converts values of type T to bytes and back. Marshal encodes a
// value into a payload and Unmarshal decodes a payload into a value.
//
// A Codec is shared by every request and channel it is used with, so
// implementations that keep state must be safe for concurrent use.
type Codec[T any] interface {
	Marshal(T) ([]byte, error)
	Unmarshal([]byte) (T, error)
}

type funcs[T any] struct {
	marshal   func(T) ([]byte, error)
	unmarshal func([]byte) (T, error)
}

func (c funcs[T]) Marshal(v T) ([]byte, error)   { return c.marshal(v) }
func (c funcs[T]) Unmarshal(b []byte) (T, error) { return c.unmarshal(b) }

// Func returns a [Codec] that calls marshal and unmarshal. The returned
// codec is as safe for concurrent use as the two functions.
func Func[T any](marshal func(T) ([]byte, error), unmarshal func([]byte) (T, error)) Codec[T] {
	return funcs[T]{marshal: marshal, unmarshal: unmarshal}
}

// Bytes returns a [Codec] that passes payloads through unchanged. It does
// not copy: Marshal returns the slice it was given and Unmarshal returns
// the payload itself. It never fails.
func Bytes() Codec[[]byte] {
	return Func(
		func(b []byte) ([]byte, error) { return b, nil },
		func(b []byte) ([]byte, error) { return b, nil },
	)
}

// String returns a [Codec] that converts between strings and their bytes,
// without any validation of the encoding. It never fails.
func String() Codec[string] {
	return Func(
		func(s string) ([]byte, error) { return []byte(s), nil },
		func(b []byte) (string, error) { return string(b), nil },
	)
}

// Binary returns a [Codec] for a pointer type P that implements
// [encoding.BinaryMarshaler] and [encoding.BinaryUnmarshaler], such as
// *Request. It is written with the type the pointer points to, as in
// Binary[Request](); P is inferred.
//
// Marshal calls MarshalBinary. Unmarshal allocates a new zero M and calls
// UnmarshalBinary on it; if that fails, it returns nil and the error.
// Errors are returned unchanged. The codec is safe for concurrent use if
// the methods of P are.
func Binary[M any, P interface {
	*M
	encoding.BinaryMarshaler
	encoding.BinaryUnmarshaler
}]() Codec[P] {
	return Func(
		func(p P) ([]byte, error) { return p.MarshalBinary() },
		func(b []byte) (P, error) {
			var m M
			p := P(&m)
			if err := p.UnmarshalBinary(b); err != nil {
				return nil, err
			}
			return p, nil
		},
	)
}

// Sender sends a request payload and returns the response payload. It is
// satisfied by *ondari.Client, and by any other value with the same Send
// method.
type Sender interface {
	Send(ctx context.Context, request []byte) ([]byte, error)
}

// Client sends typed requests through a [Sender], encoding each request and
// decoding each response with a [Codec]. It is safe for concurrent use if
// the Sender and the codecs are. Create one with [NewClient].
type Client[Req, Resp any] struct {
	sender   Sender
	request  Codec[Req]
	response Codec[Resp]
}

// NewClient returns a [Client] that encodes requests with request, sends
// them through sender and decodes responses with response.
func NewClient[Req, Resp any](sender Sender, request Codec[Req], response Codec[Resp]) *Client[Req, Resp] {
	return &Client[Req, Resp]{sender: sender, request: request, response: response}
}

// Send encodes req, sends it through the Sender and decodes the response.
//
// If encoding fails, Send returns the error wrapped as "codec: marshal
// request" without sending anything. Errors from the Sender are returned
// unchanged, so errors.Is with ondari.ErrNotSent and ondari.ErrNoResponse
// still works. If decoding fails, Send returns the error wrapped as "codec:
// unmarshal response". In every error case Send returns the zero value of
// Resp. The original errors can be reached with [errors.Is] and
// [errors.As].
func (c *Client[Req, Resp]) Send(ctx context.Context, req Req) (Resp, error) {
	var zero Resp
	payload, err := c.request.Marshal(req)
	if err != nil {
		return zero, fmt.Errorf("codec: marshal request: %w", err)
	}
	raw, err := c.sender.Send(ctx, payload)
	if err != nil {
		return zero, err
	}
	resp, err := c.response.Unmarshal(raw)
	if err != nil {
		return zero, fmt.Errorf("codec: unmarshal response: %w", err)
	}
	return resp, nil
}

// Handler adapts a typed function to a [mux.Handler] of payloads, as
// expected by ondari.Serve and ondari.ServeConn. The returned handler
// decodes the payload with request, calls fn and encodes its result with
// response.
//
// If decoding fails, fn is not called and the error is returned wrapped as
// "codec: unmarshal request". Errors returned by fn are passed through
// unchanged. If encoding fails, the error is returned wrapped as "codec:
// marshal response". The returned handler is safe for concurrent use if fn
// and the codecs are.
func Handler[Req, Resp any](request Codec[Req], response Codec[Resp], fn func(ctx context.Context, req Req) (Resp, error)) mux.HandlerFunc {
	return func(ctx context.Context, payload []byte) ([]byte, error) {
		req, err := request.Unmarshal(payload)
		if err != nil {
			return nil, fmt.Errorf("codec: unmarshal request: %w", err)
		}
		resp, err := fn(ctx, req)
		if err != nil {
			return nil, err
		}
		out, err := response.Marshal(resp)
		if err != nil {
			return nil, fmt.Errorf("codec: marshal response: %w", err)
		}
		return out, nil
	}
}
