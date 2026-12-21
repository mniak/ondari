// Command proxy-forward translates between two protocols. Clients speak a
// line-based text protocol over TCP to the proxy; the proxy forwards each
// request with ondari.Forward to a backend that speaks a length-prefixed,
// tagged protocol over a Unix socket.
//
//	go run ./examples/proxy-forward
package main

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
	"github.com/mniak/ondari/transport/tcp"
	"github.com/mniak/ondari/transport/unix"
)

var (
	frontProtocol = ondari.Options(
		ondari.WithFraming(framing.Terminated(framing.Byte('\n'))),
	)
	backendProtocol = ondari.Options(
		ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)),
		ondari.WithMux(mux.TagPrefix(4)),
	)
)

var backendUpperCaseHandler = ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
	return append([]byte("backend says "), bytes.ToUpper(request)...), nil
})

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dir, err := os.MkdirTemp("", "ondari")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	socket := filepath.Join(dir, "backend.sock")

	backend, err := unix.Listen(ctx, socket)
	if err != nil {
		return err
	}
	go ondari.Serve(ctx, backend, backendUpperCaseHandler, backendProtocol)

	upstream, err := unix.Dial(ctx, socket, ondari.ClientOptions(backendProtocol, ondari.WithReconnect(nil)))
	if err != nil {
		return err
	}
	defer upstream.Close()

	front, err := tcp.Listen(ctx, "127.0.0.1:0")
	if err != nil {
		return err
	}
	go ondari.Serve(ctx, front, ondari.Forward(upstream), frontProtocol)

	var wg sync.WaitGroup
	for i := range 3 {
		wg.Go(func() {
			client, err := tcp.Dial(ctx, front.Addr().String(), frontProtocol)
			if err != nil {
				log.Print(err)
				return
			}
			defer client.Close()
			request := fmt.Sprintf("hello from client %d", i)
			response, err := client.Send(ctx, []byte(request))
			if err != nil {
				log.Print(err)
				return
			}
			fmt.Printf("%s -> %s\n", request, response)
		})
	}
	wg.Wait()
	return nil
}
