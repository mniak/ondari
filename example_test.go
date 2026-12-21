package ondari_test

import (
	"bytes"
	"context"
	"fmt"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/internal/testchan"
	"github.com/mniak/ondari/mux"
)

func Example() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	clientEnd, serverEnd := testchan.Pair()

	go ondari.ServeConn(ctx, serverEnd,
		func(_ context.Context, request []byte) ([]byte, error) { return bytes.ToUpper(request), nil },
		ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)),
		ondari.WithMux(mux.IDPrefix(4)),
	)

	client, err := ondari.NewClient(clientEnd,
		ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)),
		ondari.WithMux(mux.IDPrefix(4)),
	)
	if err != nil {
		panic(err)
	}
	defer client.Close()

	response, err := client.Do(ctx, []byte("hello"))
	if err != nil {
		panic(err)
	}
	fmt.Println(string(response))
	// Output: HELLO
}
