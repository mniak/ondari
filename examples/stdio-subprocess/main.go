// Command stdio-subprocess talks to a worker subprocess through its standard
// input and output, as language servers and plugins do. The program starts
// itself again with -worker, and that copy serves the protocol on its own
// stdin and stdout.
//
//	go run ./examples/stdio-subprocess
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
	"github.com/mniak/ondari/transport/stdio"
)

var protocol = ondari.NewProtocol(framing.LengthPrefix(framing.Uint16BE), mux.Sequential())

func main() {
	worker := flag.Bool("worker", false, "serve on stdin and stdout")
	flag.Parse()

	if *worker {
		log.SetPrefix("worker: ")
		if err := stdio.Serve(context.Background(), squareHandler, protocol); err != nil {
			log.Print(err)
		}
		return
	}
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

var squareHandler = ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
	n, err := strconv.Atoi(string(request))
	if err != nil {
		return nil, err
	}
	log.Printf("squaring %d in pid %d", n, os.Getpid())
	return []byte(strconv.Itoa(n * n)), nil
})

func run() error {
	ctx := context.Background()

	self, err := os.Executable()
	if err != nil {
		return err
	}
	command := stdio.NewCommand(self, "-worker")
	command.Stderr = os.Stderr

	client, err := stdio.Dial(ctx, command, protocol)
	if err != nil {
		return err
	}
	defer client.Close()

	for _, n := range []string{"3", "12", "99"} {
		response, err := client.Send(ctx, []byte(n))
		if err != nil {
			return err
		}
		fmt.Printf("%s squared is %s (parent pid %d)\n", n, response, os.Getpid())
	}
	return nil
}
