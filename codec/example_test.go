package codec_test

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/mniak/ondari/codec"
)

type Point struct{ X, Y uint16 }

func (p *Point) MarshalBinary() ([]byte, error) {
	return binary.BigEndian.AppendUint16(binary.BigEndian.AppendUint16(nil, p.X), p.Y), nil
}

func (p *Point) UnmarshalBinary(b []byte) error {
	if len(b) != 4 {
		return errors.New("point: need 4 bytes")
	}
	p.X, p.Y = binary.BigEndian.Uint16(b), binary.BigEndian.Uint16(b[2:])
	return nil
}

type senderFunc func(context.Context, []byte) ([]byte, error)

func (f senderFunc) Send(ctx context.Context, request []byte) ([]byte, error) { return f(ctx, request) }

func ExampleBinary() {
	c := codec.Binary[Point]()

	b, _ := c.Marshal(&Point{X: 1, Y: 2})
	fmt.Printf("% x\n", b)

	p, _ := c.Unmarshal([]byte{0, 3, 0, 4})
	fmt.Println(*p)

	_, err := c.Unmarshal([]byte{1})
	fmt.Println(err)
	// Output:
	// 00 01 00 02
	// {3 4}
	// point: need 4 bytes
}

func ExampleFunc() {
	ints := codec.Func(
		func(n int) ([]byte, error) { return []byte(strconv.Itoa(n)), nil },
		func(b []byte) (int, error) { return strconv.Atoi(string(b)) },
	)

	b, _ := ints.Marshal(42)
	n, _ := ints.Unmarshal(b)
	fmt.Println(string(b), n)
	// Output: 42 42
}

func ExampleString() {
	c := codec.String()
	b, _ := c.Marshal("hello")
	s, _ := c.Unmarshal(b)
	fmt.Println(b, s)
	// Output: [104 101 108 108 111] hello
}

func ExampleHandler() {
	handler := codec.Handler(codec.String(), codec.String(), func(ctx context.Context, req string) (string, error) {
		return strings.ToUpper(req), nil
	})

	out, err := handler(context.Background(), []byte("hello"))
	fmt.Println(string(out), err)
	// Output: HELLO <nil>
}

func ExampleNewClient() {
	handler := codec.Handler(codec.Binary[Point](), codec.String(), func(ctx context.Context, p *Point) (string, error) {
		return fmt.Sprintf("x=%d y=%d", p.X, p.Y), nil
	})

	client := codec.NewClient(senderFunc(handler), codec.Binary[Point](), codec.String())
	resp, err := client.Send(context.Background(), &Point{X: 5, Y: 7})
	fmt.Println(resp, err)
	// Output: x=5 y=7 <nil>
}

func ExampleClient_Send_errors() {
	broken := senderFunc(func(context.Context, []byte) ([]byte, error) {
		return []byte{1}, nil
	})
	client := codec.NewClient(broken, codec.String(), codec.Binary[Point]())

	_, err := client.Send(context.Background(), "hello")
	fmt.Println(err)
	// Output: codec: unmarshal response: point: need 4 bytes
}
