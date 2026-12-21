// Command serial-echo serves or calls a protocol over a serial port.
//
// Without flags it lists the serial ports present. To try it without
// hardware, create a pair of connected virtual ports with socat:
//
//	socat -d -d pty,raw,echo=0,link=/tmp/ttyA pty,raw,echo=0,link=/tmp/ttyB
//	go run ./examples/serial-echo -serve /tmp/ttyA
//	go run ./examples/serial-echo -connect /tmp/ttyB hello world
//
// Run it from the transport/serial directory, which is its own module.
package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"time"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
	"github.com/mniak/ondari/transport/serial"
)

var protocol = ondari.NewProtocol(framing.Enclosed(framing.Byte(0x02), framing.Byte(0x03)), mux.Sequential())

var upperCaseHandler = ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
	return bytes.ToUpper(request), nil
})

func main() {
	serve := flag.String("serve", "", "serve on this port")
	connect := flag.String("connect", "", "connect to this port")
	baud := flag.Int("baud", 115200, "speed in bits per second")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	var err error
	switch {
	case *serve != "":
		log.Printf("serving on %s at %d baud", *serve, *baud)
		err = serial.Serve(ctx, *serve, upperCaseHandler, protocol, serial.Baud(*baud))
	case *connect != "":
		err = call(ctx, *connect, *baud, flag.Args())
	default:
		err = list()
	}
	if err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}

func list() error {
	ports, err := serial.Ports()
	if err != nil {
		return err
	}
	if len(ports) == 0 {
		fmt.Println("no serial ports found")
	}
	for _, port := range ports {
		fmt.Println(port)
	}
	return nil
}

func call(ctx context.Context, port string, baud int, words []string) error {
	client, err := serial.Dial(ctx, port, protocol, ondari.WithRequestTimeout(2*time.Second), serial.Baud(baud))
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
