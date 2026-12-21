// Command length-prefix-tagged sends many requests at once over one
// connection. Each request carries a 4-byte tag, so the server answers them
// concurrently and out of order, and the client still matches every response
// to its request.
//
//	go run ./examples/length-prefix-tagged
package main

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/channel"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
)

var protocol = ondari.Options(
	ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)),
	ondari.WithMux(mux.TagPrefix(4)),
)

var slowReplyHandler = ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
	time.Sleep(time.Duration(rand.IntN(50)) * time.Millisecond)
	fmt.Printf("server answered %s\n", request)
	return append([]byte("reply to "), request...), nil
})

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ln := channel.Listen()
	go ondari.Serve(ctx, ln, slowReplyHandler, protocol)

	client, err := ondari.Connect(ctx, ln, protocol)
	if err != nil {
		return err
	}
	defer client.Close()

	start := time.Now()
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			request := fmt.Sprintf("request-%d", i)
			response, err := client.Send(ctx, []byte(request))
			if err != nil {
				log.Printf("%s: %v", request, err)
				return
			}
			fmt.Printf("client got   %s -> %s\n", request, response)
		})
	}
	wg.Wait()
	fmt.Printf("8 requests answered concurrently in %v\n", time.Since(start).Round(time.Millisecond))
	return nil
}
