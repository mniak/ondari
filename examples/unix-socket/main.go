// Command unix-socket serves and calls a protocol over a Unix domain socket,
// the usual way for processes on the same machine to talk without opening a
// network port.
//
//	go run ./examples/unix-socket
//	go run ./examples/unix-socket -serve /tmp/ondari.sock
//	go run ./examples/unix-socket -connect /tmp/ondari.sock hello
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
	"github.com/mniak/ondari/transport/unix"
)

var protocol = ondari.NewProtocol(framing.LengthPrefix(framing.Uint16BE), mux.Sequential())

var whoAmIHandler = ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
	return fmt.Appendf(nil, "pid %d got %q", os.Getpid(), request), nil
})

func main() {
	serve := flag.String("serve", "", "only serve on this socket path")
	connect := flag.String("connect", "", "only connect to this socket path")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	var err error
	switch {
	case *serve != "":
		log.Printf("serving on %s", *serve)
		err = unix.Serve(ctx, *serve, whoAmIHandler, protocol)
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

	dir, err := os.MkdirTemp("", "ondari")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "example.sock")

	ln, err := unix.Listen(ctx, path)
	if err != nil {
		return err
	}
	go ondari.Serve(ctx, ln, whoAmIHandler, protocol)

	return call(ctx, path, []string{"hello"})
}

func call(ctx context.Context, path string, words []string) error {
	client, err := unix.Dial(ctx, path, protocol)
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
