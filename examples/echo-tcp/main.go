// Command echo-tcp serves and calls an upper-casing protocol over TCP.
//
// Without flags it starts a server and a client in the same process:
//
//	go run ./examples/echo-tcp
//
// The two sides can also run apart:
//
//	go run ./examples/echo-tcp -serve 127.0.0.1:1500
//	go run ./examples/echo-tcp -connect 127.0.0.1:1500 hello world
package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
	"github.com/mniak/ondari/transport/tcp"
)

var protocol = ondari.NewProtocol(framing.LengthPrefix(framing.Uint16BE), mux.Sequential())

var upperCaseHandler = ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
	return bytes.ToUpper(request), nil
})

func main() {
	serve := flag.String("serve", "", "only serve on this address")
	connect := flag.String("connect", "", "only connect to this address")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	var err error
	switch {
	case *serve != "":
		log.Printf("serving on %s", *serve)
		err = tcp.Serve(ctx, *serve, upperCaseHandler, protocol)
	case *connect != "":
		err = call(ctx, *connect, flag.Args())
	default:
		err = both(ctx)
	}
	if err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}

func both(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	ln, err := tcp.Listen(ctx, "127.0.0.1:0")
	if err != nil {
		return err
	}
	go ondari.Serve(ctx, ln, upperCaseHandler, protocol)

	return call(ctx, ln.Addr().String(), []string{"hello", "ondari"})
}

func call(ctx context.Context, address string, words []string) error {
	client, err := tcp.Dial(ctx, address, protocol)
	if err != nil {
		return err
	}
	defer client.Close()

	for _, word := range words {
		response, err := client.Send(ctx, []byte(word))
		if err != nil {
			return err
		}
		fmt.Printf("%s -> %s\n", word, response)
	}
	return nil
}
