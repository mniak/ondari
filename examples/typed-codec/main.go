// Command typed-codec exchanges Go values instead of bytes. Requests and
// responses implement encoding.BinaryMarshaler and BinaryUnmarshaler, and
// codec.Binary turns them into frames.
//
//	go run ./examples/typed-codec
package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/channel"
	"github.com/mniak/ondari/codec"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
)

type Transfer struct {
	From, To uint32
	Cents    uint64
}

func (t *Transfer) MarshalBinary() ([]byte, error) {
	b := binary.BigEndian.AppendUint32(nil, t.From)
	b = binary.BigEndian.AppendUint32(b, t.To)
	return binary.BigEndian.AppendUint64(b, t.Cents), nil
}

func (t *Transfer) UnmarshalBinary(b []byte) error {
	if len(b) != 16 {
		return errors.New("transfer: need 16 bytes")
	}
	t.From = binary.BigEndian.Uint32(b)
	t.To = binary.BigEndian.Uint32(b[4:])
	t.Cents = binary.BigEndian.Uint64(b[8:])
	return nil
}

type Receipt struct {
	Approved bool
	Reason   string
}

func (r *Receipt) MarshalBinary() ([]byte, error) {
	status := byte(0)
	if r.Approved {
		status = 1
	}
	return append([]byte{status}, r.Reason...), nil
}

func (r *Receipt) UnmarshalBinary(b []byte) error {
	if len(b) == 0 {
		return errors.New("receipt: empty")
	}
	r.Approved = b[0] == 1
	r.Reason = string(b[1:])
	return nil
}

var protocol = ondari.Options(
	ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)),
	ondari.WithMux(mux.TagPrefix(2)),
)

func authorizeTransfer(_ context.Context, t *Transfer) (*Receipt, error) {
	if t.Cents > 100_00 {
		return &Receipt{Reason: "over the limit"}, nil
	}
	return &Receipt{Approved: true, Reason: "ok"}, nil
}

var authorizeTransferHandler = codec.Handler(codec.Binary[Transfer](), codec.Binary[Receipt](), authorizeTransfer)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ln := channel.Listen()
	go ondari.Serve(ctx, ln, authorizeTransferHandler, protocol)

	conn, err := ondari.Connect(ctx, ln, protocol)
	if err != nil {
		return err
	}
	defer conn.Close()

	client := codec.NewClient(conn, codec.Binary[Transfer](), codec.Binary[Receipt]())
	for _, transfer := range []*Transfer{
		{From: 1, To: 2, Cents: 25_00},
		{From: 1, To: 3, Cents: 500_00},
	} {
		receipt, err := client.Send(ctx, transfer)
		if err != nil {
			return err
		}
		fmt.Printf("%+v -> %+v\n", *transfer, *receipt)
	}
	return nil
}
