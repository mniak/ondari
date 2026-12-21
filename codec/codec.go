package codec

import (
	"context"
	"encoding"
	"fmt"
)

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

func Func[T any](marshal func(T) ([]byte, error), unmarshal func([]byte) (T, error)) Codec[T] {
	return funcs[T]{marshal: marshal, unmarshal: unmarshal}
}

func Bytes() Codec[[]byte] {
	return Func(
		func(b []byte) ([]byte, error) { return b, nil },
		func(b []byte) ([]byte, error) { return b, nil },
	)
}

func String() Codec[string] {
	return Func(
		func(s string) ([]byte, error) { return []byte(s), nil },
		func(b []byte) (string, error) { return string(b), nil },
	)
}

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

type Doer interface {
	Do(ctx context.Context, request []byte) ([]byte, error)
}

type Client[Req, Resp any] struct {
	doer     Doer
	request  Codec[Req]
	response Codec[Resp]
}

func NewClient[Req, Resp any](doer Doer, request Codec[Req], response Codec[Resp]) *Client[Req, Resp] {
	return &Client[Req, Resp]{doer: doer, request: request, response: response}
}

func (c *Client[Req, Resp]) Do(ctx context.Context, req Req) (Resp, error) {
	var zero Resp
	payload, err := c.request.Marshal(req)
	if err != nil {
		return zero, fmt.Errorf("codec: marshal request: %w", err)
	}
	raw, err := c.doer.Do(ctx, payload)
	if err != nil {
		return zero, err
	}
	resp, err := c.response.Unmarshal(raw)
	if err != nil {
		return zero, fmt.Errorf("codec: unmarshal response: %w", err)
	}
	return resp, nil
}

func Handler[Req, Resp any](request Codec[Req], response Codec[Resp], fn func(ctx context.Context, req Req) (Resp, error)) func(ctx context.Context, payload []byte) ([]byte, error) {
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
