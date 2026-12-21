package mux_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/mniak/ondari/channel"
	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
)

func connect(strategy mux.Strategy, handler mux.Handler) (mux.Requester, func()) {
	clientEnd, serverEnd := channel.Pipe()
	frames := framing.LengthPrefix(framing.Uint16BE)

	responder, err := strategy.Responder(mux.Link{Conn: serverEnd, Framer: frames.NewFramer(serverEnd)})
	if err != nil {
		panic(err)
	}
	requester, err := strategy.Requester(mux.Link{Conn: clientEnd, Framer: frames.NewFramer(clientEnd)})
	if err != nil {
		panic(err)
	}

	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = responder.Serve(context.Background(), handler)
	}()
	return requester, func() {
		requester.Close()
		serverEnd.Close()
		<-served
	}
}

var echoUpper = mux.HandlerFunc(func(_ context.Context, request []byte) ([]byte, error) {
	return bytes.ToUpper(request), nil
})

func ExampleSequential() {
	requester, stop := connect(mux.Sequential(), echoUpper)
	defer stop()

	for _, word := range []string{"one", "two"} {
		response, err := requester.Send(context.Background(), []byte(word))
		if err != nil {
			fmt.Println(err)
			return
		}
		fmt.Println(string(response))
	}
	// Output:
	// ONE
	// TWO
}

func ExamplePipelined() {
	requester, stop := connect(mux.Pipelined(8), echoUpper)
	defer stop()

	words := []string{"alpha", "beta", "gamma"}
	responses := make([]string, len(words))
	var wg sync.WaitGroup
	for i, word := range words {
		wg.Add(1)
		go func() {
			defer wg.Done()
			response, err := requester.Send(context.Background(), []byte(word))
			if err != nil {
				responses[i] = err.Error()
				return
			}
			responses[i] = string(response)
		}()
	}
	wg.Wait()
	fmt.Println(responses)
	// Output: [ALPHA BETA GAMMA]
}

func ExampleTagPrefix() {
	handler := func(_ context.Context, request []byte) ([]byte, error) {
		if string(request) == "slow" {
			time.Sleep(50 * time.Millisecond)
		}
		return bytes.ToUpper(request), nil
	}
	requester, stop := connect(mux.TagPrefix(4), mux.HandlerFunc(handler))
	defer stop()

	order := make(chan string, 2)
	var wg sync.WaitGroup
	for _, word := range []string{"slow", "fast"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			response, err := requester.Send(context.Background(), []byte(word))
			if err != nil {
				order <- err.Error()
				return
			}
			order <- string(response)
		}()
		time.Sleep(10 * time.Millisecond)
	}
	wg.Wait()
	close(order)
	for response := range order {
		fmt.Println(response)
	}
	// Output:
	// FAST
	// SLOW
}

func ExampleTagged() {
	strategy := mux.Tagged(mux.Prefix(2), mux.Quarantine(mux.SequentialTags(2), time.Minute))
	requester, stop := connect(strategy, echoUpper)
	defer stop()

	response, err := requester.Send(context.Background(), []byte("tagged"))
	fmt.Println(string(response), err)
	// Output: TAGGED <nil>
}

func ExamplePrefix() {
	tagger := mux.Prefix(2)

	frame, _ := tagger.Wrap("\x00\x07", []byte("hello"))
	fmt.Printf("% x\n", frame)

	tag, payload, _ := tagger.Unwrap(frame)
	fmt.Printf("% x %s\n", tag, payload)

	_, _, err := tagger.Unwrap([]byte{1})
	fmt.Println(errors.Is(err, mux.ErrShortFrame))
	// Output:
	// 00 07 68 65 6c 6c 6f
	// 00 07 hello
	// true
}

func ExampleSequentialTags() {
	pool := mux.SequentialTags(1).NewPool()

	first, _ := pool.Acquire()
	second, _ := pool.Acquire()
	fmt.Printf("%x %x\n", first, second)

	pool.Release(first)
	pool.Abandon(second)
	// Output: 01 02
}

func ExampleNotSent() {
	err := mux.NotSent(context.Canceled)
	fmt.Println(errors.Is(err, mux.ErrNotSent), errors.Is(err, context.Canceled))
	fmt.Println(err)

	again := mux.NoResponse(err)
	fmt.Println(errors.Is(again, mux.ErrNoResponse))
	// Output:
	// true true
	// context canceled
	// false
}

func ExampleRequester_Close() {
	requester, stop := connect(mux.TagPrefix(4), echoUpper)
	defer stop()

	requester.Close()
	fmt.Println(errors.Is(requester.Err(), mux.ErrClosed))

	_, err := requester.Send(context.Background(), []byte("late"))
	fmt.Println(errors.Is(err, mux.ErrNotSent), errors.Is(err, mux.ErrClosed))
	// Output:
	// true
	// true true
}
