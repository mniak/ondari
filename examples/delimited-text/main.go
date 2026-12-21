// Command delimited-text serves a line-based text protocol over TCP: each
// message ends with "\r\n", and requests are answered one at a time. Typed
// as strings through a codec, it can also be spoken with plain text, as with
// telnet or nc.
//
//	go run ./examples/delimited-text
//	go run ./examples/delimited-text -serve 127.0.0.1:1500   # then: nc 127.0.0.1 1500
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/codec"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
	"github.com/mniak/ondari/transport/tcp"
)

var protocol = ondari.NewProtocol(framing.Terminated(framing.String("\r\n")), mux.Sequential())

var textCommandHandler = codec.Handler(codec.String(), codec.String(), func(_ context.Context, command string) (string, error) {
	verb, arg, _ := strings.Cut(command, " ")
	switch strings.ToUpper(verb) {
	case "UPPER":
		return "OK " + strings.ToUpper(arg), nil
	case "REVERSE":
		r := []rune(arg)
		for i, j := 0, len(r)-1; i < j; i, j = i+1, j-1 {
			r[i], r[j] = r[j], r[i]
		}
		return "OK " + string(r), nil
	default:
		return "ERR unknown command " + verb, nil
	}
})

func main() {
	serve := flag.String("serve", "", "only serve on this address")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	var err error
	if *serve != "" {
		log.Printf("serving on %s", *serve)
		err = tcp.Serve(ctx, *serve, textCommandHandler, protocol)
	} else {
		err = run(ctx)
	}
	if err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	ln, err := tcp.Listen(ctx, "127.0.0.1:0")
	if err != nil {
		return err
	}
	go ondari.Serve(ctx, ln, textCommandHandler, protocol)

	conn, err := tcp.Dial(ctx, ln.Addr().String(), protocol)
	if err != nil {
		return err
	}
	defer conn.Close()
	client := codec.NewClient(conn, codec.String(), codec.String())
	for _, command := range []string{"UPPER hello", "REVERSE ondari", "PING"} {
		response, err := client.Send(ctx, command)
		if err != nil {
			return err
		}
		fmt.Printf("%-16s -> %s\n", command, response)
	}

	raw, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		return err
	}
	defer raw.Close()
	fmt.Fprint(raw, "upper over a raw socket\r\n")
	line, err := bufio.NewReader(raw).ReadString('\n')
	if err != nil {
		return err
	}
	fmt.Printf("raw socket       -> %q\n", line)
	return nil
}
