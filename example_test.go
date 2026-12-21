package ondari_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/channel"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/internal/testchan"
	"github.com/mniak/ondari/mux"
)

func Example() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	clientEnd, serverEnd := testchan.Pair()

	go ondari.ServeConn(ctx, serverEnd,
		ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) { return bytes.ToUpper(request), nil }),
		ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)),
		ondari.WithMux(mux.TagPrefix(4)),
	)

	client, err := ondari.NewClient(clientEnd,
		ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)),
		ondari.WithMux(mux.TagPrefix(4)),
	)
	if err != nil {
		panic(err)
	}
	defer client.Close()

	response, err := client.Do(ctx, []byte("hello"))
	if err != nil {
		panic(err)
	}
	fmt.Println(string(response))
	// Output: HELLO
}

func ExampleNewClient() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	clientEnd, serverEnd := channel.Pipe()
	go ondari.ServeConn(ctx, serverEnd, ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		return append([]byte("echo: "), request...), nil
	}))

	client, err := ondari.NewClient(clientEnd)
	if err != nil {
		panic(err)
	}
	defer client.Close()

	response, err := client.Do(ctx, []byte("ping"))
	if err != nil {
		panic(err)
	}
	fmt.Println(string(response))
	// Output: echo: ping
}

func ExampleServe() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	protocol := ondari.Options(
		ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)),
		ondari.WithMux(mux.TagPrefix(4)),
	)

	listener := channel.Listen()
	done := make(chan error, 1)
	go func() {
		done <- ondari.Serve(ctx, listener, ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
			return bytes.ToUpper(request), nil
		}), protocol)
	}()

	client, err := ondari.Dial(ctx, listener, protocol)
	if err != nil {
		panic(err)
	}
	response, err := client.Do(ctx, []byte("hello"))
	if err != nil {
		panic(err)
	}
	fmt.Println(string(response))

	client.Close()
	cancel()
	fmt.Println(<-done)
	// Output:
	// HELLO
	// context canceled
}

func ExampleDial() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	listener := channel.Listen()
	go ondari.Serve(ctx, listener, ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		return bytes.Repeat(request, 2), nil
	}))

	client, err := ondari.Dial(ctx, listener,
		ondari.WithReconnect(ondari.ExponentialBackoff(10*time.Millisecond, time.Second)),
		ondari.WithRequestTimeout(time.Second),
	)
	if err != nil {
		panic(err)
	}
	defer client.Close()

	response, err := client.Do(ctx, []byte("ab"))
	if err != nil {
		panic(err)
	}
	fmt.Println(string(response))
	// Output: abab
}

func ExampleServeConn() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	clientEnd, serverEnd := channel.Pipe()
	done := make(chan error, 1)
	go func() {
		done <- ondari.ServeConn(ctx, serverEnd, ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
			return []byte(strconv.Itoa(len(request))), nil
		}))
	}()

	client, err := ondari.NewClient(clientEnd)
	if err != nil {
		panic(err)
	}
	response, err := client.Do(ctx, []byte("four"))
	if err != nil {
		panic(err)
	}
	fmt.Println(string(response))

	cancel()
	fmt.Println(<-done)
	client.Close()
	// Output:
	// 4
	// context canceled
}

func ExampleClient_Do_errors() {
	clientEnd, _ := channel.Pipe()
	client, err := ondari.NewClient(clientEnd)
	if err != nil {
		panic(err)
	}
	client.Close()

	_, err = client.Do(context.Background(), []byte("late"))
	fmt.Println(errors.Is(err, ondari.ErrNotSent))
	fmt.Println(errors.Is(err, ondari.ErrNoResponse))
	fmt.Println(errors.Is(err, ondari.ErrClosed))
	fmt.Println(client.Err())
	// Output:
	// true
	// false
	// true
	// mux: closed
}

func ExampleChain() {
	tag := func(name string) ondari.Middleware {
		return ondari.MiddlewareFunc(func(next ondari.Handler) ondari.Handler {
			return ondari.HandlerFunc(func(ctx context.Context, request []byte) ([]byte, error) {
				response, err := next.Handle(ctx, append(request, name...))
				return append(response, name...), err
			})
		})
	}
	handler := ondari.Chain(ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		return append(request, '|'), nil
	}), tag("a"), tag("b"))

	response, _ := handler.Handle(context.Background(), []byte("x"))
	fmt.Println(string(response))
	// Output: xab|ba
}

func ExampleForward() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	backendClient, backendServer := channel.Pipe()
	go ondari.ServeConn(ctx, backendServer, ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		return bytes.ToUpper(request), nil
	}))
	upstream, err := ondari.NewClient(backendClient)
	if err != nil {
		panic(err)
	}
	defer upstream.Close()

	front := channel.Listen()
	go ondari.Serve(ctx, front, ondari.Forward(upstream),
		ondari.WithFraming(framing.LengthPrefix(framing.Uint8)),
	)

	client, err := ondari.Dial(ctx, front, ondari.WithFraming(framing.LengthPrefix(framing.Uint8)))
	if err != nil {
		panic(err)
	}
	defer client.Close()

	response, err := client.Do(ctx, []byte("proxied"))
	if err != nil {
		panic(err)
	}
	fmt.Println(string(response))
	// Output: PROXIED
}

func ExampleExponentialBackoff() {
	backoff := ondari.ExponentialBackoff(100*time.Millisecond, time.Second)
	for failures := 1; failures <= 5; failures++ {
		fmt.Println(backoff.Delay(failures))
	}
	// Output:
	// 100ms
	// 200ms
	// 400ms
	// 800ms
	// 1s
}

func ExampleWithErrorResponder() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	clientEnd, serverEnd := channel.Pipe()
	go ondari.ServeConn(ctx, serverEnd,
		ondari.HandlerFunc(func(context.Context, []byte) ([]byte, error) { return nil, errors.New("unsupported") }),
		ondari.WithErrorResponder(ondari.ErrorResponderFunc(func(_ context.Context, _ []byte, err error) []byte {
			return []byte("error: " + err.Error())
		})),
	)

	client, err := ondari.NewClient(clientEnd)
	if err != nil {
		panic(err)
	}
	defer client.Close()

	response, err := client.Do(ctx, []byte("anything"))
	if err != nil {
		panic(err)
	}
	fmt.Println(string(response))
	// Output: error: unsupported
}
