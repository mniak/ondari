// Command websocket-echo serves a protocol over WebSocket, next to a plain
// HTTP route, and calls it with several requests in flight at once.
//
//	go run ./examples/websocket-echo
//	go run ./examples/websocket-echo -serve 127.0.0.1:8080
//
// Run it from the transport/websocket directory, which is its own module.
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"time"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
	"github.com/mniak/ondari/transport/websocket"
)

var protocol = ondari.Options(
	ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)),
	ondari.WithMux(mux.TagPrefix(4)),
)

var upperCaseHandler = ondari.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
	return bytes.ToUpper(request), nil
})

func routes() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok\n") })
	m.Handle("/rpc", websocket.Handler(upperCaseHandler, protocol, websocket.WithErrorHandler(func(err error) {
		log.Printf("websocket: %v", err)
	})))
	return m
}

func main() {
	serve := flag.String("serve", "", "only serve on this address")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	var err error
	if *serve != "" {
		log.Printf("serving ws://%s/rpc and http://%s/health", *serve, *serve)
		srv := &http.Server{Addr: *serve, Handler: routes(), ReadHeaderTimeout: 10 * time.Second}
		context.AfterFunc(ctx, func() { srv.Close() })
		err = srv.ListenAndServe()
	} else {
		err = run(ctx)
	}
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: routes(), ReadHeaderTimeout: 10 * time.Second}
	go srv.Serve(ln)
	defer srv.Close()

	client, err := websocket.Dial(ctx, "ws://"+ln.Addr().String()+"/rpc", protocol)
	if err != nil {
		return err
	}
	defer client.Close()

	var wg sync.WaitGroup
	for _, word := range []string{"over", "a", "websocket"} {
		wg.Go(func() {
			response, err := client.Send(ctx, []byte(word))
			if err != nil {
				log.Print(err)
				return
			}
			fmt.Printf("%s -> %s\n", word, response)
		})
	}
	wg.Wait()
	return nil
}
