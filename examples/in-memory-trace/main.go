// Command in-memory-trace runs a protocol over an in-memory pipe and shows
// what travels on it, at two levels: channel.Trace reports the raw bytes of
// every read and write, and a framing observer reports whole frames.
// Both help when a protocol does not behave as expected.
//
//	go run ./examples/in-memory-trace
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/channel"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
)

var upperCaseHandler = ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
	return []byte(strings.ToUpper(string(request))), nil
})

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	protocol := ondari.Options(
		ondari.WithFraming(framing.Enclosed(framing.Byte(0x02), framing.Byte(0x03))),
		ondari.WithMux(mux.TagPrefix(2)),
	)

	clientEnd, serverEnd := channel.Pipe()
	go ondari.ServeConn(ctx, serverEnd, upperCaseHandler, protocol)

	fmt.Println("== raw bytes seen by the client ==")
	traced := channel.Trace(clientEnd, channel.TraceTo(os.Stdout))
	client, err := ondari.NewClient(traced, ondari.ClientOptions(protocol,
		ondari.WithObserver(framing.ObserverFunc(func(dir framing.Direction, frame []byte) {
			fmt.Printf("frame %s: % x\n", dir, frame)
		})),
	))
	if err != nil {
		return err
	}

	response, err := client.Send(ctx, []byte("hi"))
	if err != nil {
		return err
	}
	fmt.Printf("== response: %s ==\n", response)
	return client.Close()
}
