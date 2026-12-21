// Command reconnect keeps a client working while its server restarts. With
// ondari.WithReconnect the client dials again, with backoff, when the
// connection breaks. A request that may have reached the old server fails
// instead of being repeated; the next one goes over the new connection.
//
//	go run ./examples/reconnect
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/transport/tcp"
)

var protocol = ondari.Options(
	ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)),
)

func serverNameHandler(name string) ondari.Handler {
	return ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
		return fmt.Appendf(nil, "%s from %s", request, name), nil
	})
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func startServer(ctx context.Context, address, name string) (string, context.CancelFunc, error) {
	ctx, cancel := context.WithCancel(ctx)
	ln, err := tcp.Listen(ctx, address)
	if err != nil {
		cancel()
		return "", nil, err
	}
	go ondari.Serve(ctx, ln, serverNameHandler(name), protocol)
	return ln.Addr().String(), cancel, nil
}

func run() error {
	ctx := context.Background()

	address, stopFirst, err := startServer(ctx, "127.0.0.1:0", "first server")
	if err != nil {
		return err
	}

	client, err := tcp.Dial(ctx, address,
		ondari.ClientOptions(protocol,
			ondari.WithReconnect(ondari.ExponentialBackoff(50*time.Millisecond, time.Second)),
			ondari.WithRequestTimeout(time.Second),
		),
	)
	if err != nil {
		return err
	}
	defer client.Close()

	send := func(request string) {
		response, err := client.Send(ctx, []byte(request))
		switch {
		case err == nil:
			fmt.Printf("%s -> %s\n", request, response)
		case errors.Is(err, ondari.ErrNotSent):
			fmt.Printf("%s -> not sent: %v\n", request, err)
		default:
			fmt.Printf("%s -> failed: %v\n", request, err)
		}
	}

	send("ping 1")

	fmt.Println("-- restarting the server --")
	stopFirst()
	time.Sleep(100 * time.Millisecond)
	_, stopSecond, err := startServer(ctx, address, "second server")
	if err != nil {
		return err
	}
	defer stopSecond()

	send("ping 2")
	send("ping 3")
	return nil
}
