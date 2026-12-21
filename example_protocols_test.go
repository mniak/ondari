package ondari_test

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/codec"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/internal/testchan"
	"github.com/mniak/ondari/mux"
)

type message struct {
	Command uint16
	Data    []byte
}

func (m *message) MarshalBinary() ([]byte, error) {
	return append(binary.BigEndian.AppendUint16(nil, m.Command), m.Data...), nil
}

func (m *message) UnmarshalBinary(b []byte) error {
	if len(b) < 2 {
		return errors.New("message too short")
	}
	m.Command = binary.BigEndian.Uint16(b)
	m.Data = b[2:]
	return nil
}

var messages = codec.Binary[message]()

func reverse(_ context.Context, m *message) (*message, error) {
	data := slices.Clone(m.Data)
	slices.Reverse(data)
	return &message{Command: m.Command + 1, Data: data}, nil
}

func run(protocol ondari.Option, request *message) *message {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clientEnd, serverEnd := testchan.Pair()

	go ondari.ServeConn(ctx, serverEnd, ondari.HandlerFunc(codec.Handler(messages, messages, reverse)), protocol)

	conn, err := ondari.NewClient(clientEnd, protocol)
	if err != nil {
		panic(err)
	}
	defer conn.Close()

	response, err := codec.NewClient(conn, messages, messages).Send(ctx, request)
	if err != nil {
		panic(err)
	}
	return response
}

func ExampleOptions_lengthPrefixWithCorrelationID() {
	protocol := ondari.Options(
		ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE)),
		ondari.WithMux(mux.TagPrefix(4)),
	)

	response := run(protocol, &message{Command: 0x10, Data: []byte{1, 2, 3}})

	fmt.Printf("%#x % x\n", response.Command, response.Data)
	// Output: 0x11 03 02 01
}

func ExampleOptions_bracketDelimited() {
	protocol := ondari.Options(
		ondari.WithFraming(framing.Enclosed(framing.Byte('['), framing.Byte(']'))),
	)

	response := run(protocol, &message{Command: 0x20, Data: []byte{0xca, 0xfe}})

	fmt.Printf("%#x % x\n", response.Command, response.Data)
	// Output: 0x21 fe ca
}

type escapeWith byte

func (e escapeWith) Escape(payload []byte, d framing.Delimiters) ([]byte, error) {
	out := make([]byte, 0, len(payload))
	for _, b := range payload {
		if b == byte(e) || b == d.End[0] {
			out = append(out, byte(e))
		}
		out = append(out, b)
	}
	return out, nil
}

func (e escapeWith) ReadBody(r *framing.BodyReader, d framing.Delimiters) ([]byte, error) {
	var body []byte
	for {
		b, err := r.ReadByte()
		if err != nil {
			return nil, err
		}
		switch b {
		case byte(e):
			if b, err = r.ReadByte(); err != nil {
				return nil, err
			}
			body = append(body, b)
		case d.End[0]:
			return body, nil
		default:
			body = append(body, b)
		}
	}
}

func ExampleOptions_angleDelimitedWithCorrelationID() {
	protocol := ondari.Options(
		ondari.WithFraming(framing.Enclosed(framing.Byte('<'), framing.Byte('>'), framing.WithEscaping(escapeWith(0x1b)))),
		ondari.WithMux(mux.TagPrefix(4)),
	)

	response := run(protocol, &message{Command: 0x30, Data: []byte{'<', 0x1b, '>'}})

	fmt.Printf("%#x % x\n", response.Command, response.Data)
	// Output: 0x31 3e 1b 3c
}

func ExampleOptions_correlationIDOutsideTheDelimiters() {
	protocol := ondari.Options(
		ondari.WithFraming(framing.Prefixed(4, framing.Enclosed(framing.Byte('<'), framing.Byte('>')))),
		ondari.WithMux(mux.TagPrefix(4)),
	)

	response := run(protocol, &message{Command: 0x40, Data: []byte{0xab, 0xcd}})

	fmt.Printf("%#x % x\n", response.Command, response.Data)
	// Output: 0x41 cd ab
}
