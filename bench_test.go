package ondari_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/mniak/ondari"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/internal/testchan"
	"github.com/mniak/ondari/mux"
)

func echoHandler(_ context.Context, request []byte) ([]byte, error) {
	return request, nil
}

func benchmarkClient(b *testing.B, protocol ondari.Option) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clientEnd, serverEnd := testchan.Pair()
	go ondari.ServeConn(ctx, serverEnd, ondari.HandlerFunc(echoHandler), protocol)
	c, err := ondari.NewClient(clientEnd, protocol)
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	payload := bytes.Repeat([]byte("x"), 64)

	b.Run("serial", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := c.Send(ctx, payload); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("parallel", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, err := c.Send(ctx, payload); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})
}

var lengthPrefixed = ondari.WithFraming(framing.LengthPrefix(framing.Uint16BE))

func BenchmarkSequential(b *testing.B) {
	benchmarkClient(b, ondari.Options(lengthPrefixed, ondari.WithMux(mux.Sequential())))
}

func BenchmarkPipelined(b *testing.B) {
	benchmarkClient(b, ondari.Options(lengthPrefixed, ondari.WithMux(mux.Pipelined(0))))
}

func BenchmarkIDPrefix(b *testing.B) {
	benchmarkClient(b, ondari.Options(lengthPrefixed, ondari.WithMux(mux.TagPrefix(4))))
}
