// Command middleware-logging wraps a handler with middleware: logging,
// a timeout, and a custom one that counts requests. An error responder turns
// handler failures into error responses, so the connection stays open.
//
//	go run ./examples/middleware-logging
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/channel"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
)

var protocol = ondari.NewProtocol(framing.Terminated(framing.Byte('\n')), mux.Sequential())

func counting(count *atomic.Int64) ondari.Middleware {
	return ondari.MiddlewareFunc(func(next ondari.Handler) ondari.Handler {
		return ondari.HandlerFunc(func(ctx context.Context, request []byte) ([]byte, error) {
			count.Add(1)
			return next.Handle(ctx, request)
		})
	})
}

func commandHandler(ctx context.Context, request []byte) ([]byte, error) {
	switch string(request) {
	case "slow":
		select {
		case <-time.After(time.Second):
			return []byte("finally"), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	case "fail":
		return nil, errors.New("something went wrong")
	default:
		return []byte(strings.ToUpper(string(request))), nil
	}
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	var count atomic.Int64

	handler := ondari.Chain(ondari.HandlerFunc(commandHandler),
		ondari.Log(logger, slog.LevelInfo),
		ondari.Timeout(100*time.Millisecond),
		counting(&count),
	)
	errorResponder := ondari.ErrorResponderFunc(func(_ context.Context, _ []byte, err error) []byte {
		return []byte("ERROR " + err.Error())
	})

	ln := channel.Listen()
	go ondari.Serve(ctx, ln, handler, protocol, ondari.WithErrorResponder(errorResponder))

	client, err := ondari.Connect(ctx, ln, protocol)
	if err != nil {
		return err
	}
	defer client.Close()

	for _, request := range []string{"hello", "slow", "fail", "still open"} {
		response, err := client.Send(ctx, []byte(request))
		if err != nil {
			return err
		}
		fmt.Printf("%-10s -> %s\n", request, response)
	}
	fmt.Printf("requests handled: %d\n", count.Load())
	return nil
}
