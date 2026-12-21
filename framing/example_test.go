package framing_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"

	"github.com/mniak/ondari/framing"
)

func ExampleLengthPrefix() {
	var channel bytes.Buffer
	f := framing.LengthPrefix(framing.Uint16BE).NewFramer(&channel)

	_ = f.WriteFrame([]byte("hello"))
	fmt.Printf("% x\n", channel.Bytes())

	frame, _ := f.ReadFrame()
	fmt.Printf("%s\n", frame)
	// Output:
	// 00 05 68 65 6c 6c 6f
	// hello
}

func ExampleEnclosed() {
	var channel bytes.Buffer
	f := framing.Enclosed(framing.Byte('<'), framing.Byte('>')).NewFramer(&channel)

	channel.WriteString("noise")
	_ = f.WriteFrame([]byte("hello"))
	fmt.Printf("%s\n", channel.String())

	frame, _ := f.ReadFrame()
	fmt.Printf("%s\n", frame)
	// Output:
	// noise<hello>
	// hello
}

func ExampleEnclosed_keepDelimiters() {
	var channel bytes.Buffer
	f := framing.Enclosed(framing.Byte('<'), framing.Byte('>'), framing.KeepDelimiters()).NewFramer(&channel)

	err := f.WriteFrame([]byte("hello"))
	fmt.Println(errors.Is(err, framing.ErrMissingDelimiters))

	_ = f.WriteFrame([]byte("<hello>"))
	frame, _ := f.ReadFrame()
	fmt.Printf("%s\n", frame)
	// Output:
	// true
	// <hello>
}

func ExampleTerminated() {
	var channel bytes.Buffer
	f := framing.Terminated(framing.String("\r\n")).NewFramer(&channel)

	_ = f.WriteFrame([]byte("first"))
	_ = f.WriteFrame([]byte("second"))
	fmt.Printf("%q\n", channel.String())

	for range 2 {
		frame, _ := f.ReadFrame()
		fmt.Printf("%s\n", frame)
	}
	// Output:
	// "first\r\nsecond\r\n"
	// first
	// second
}

func ExampleTerminated_rejected() {
	var channel bytes.Buffer
	f := framing.Terminated(framing.Byte('\n'), framing.MaxSize(4)).NewFramer(&channel)

	err := f.WriteFrame([]byte("a\nb"))
	fmt.Println(errors.Is(err, framing.ErrRejected), errors.Is(err, framing.ErrDelimiterInPayload))

	err = f.WriteFrame([]byte("too long"))
	fmt.Println(errors.Is(err, framing.ErrRejected), errors.Is(err, framing.ErrFrameTooLarge))

	fmt.Println(channel.Len())
	// Output:
	// true true
	// true true
	// 0
}

func ExampleFixed() {
	var channel bytes.Buffer
	f := framing.Fixed(4).NewFramer(&channel)

	_ = f.WriteFrame([]byte("abcd"))
	err := f.WriteFrame([]byte("abc"))
	fmt.Println(errors.Is(err, framing.ErrRejected))

	frame, _ := f.ReadFrame()
	fmt.Printf("%s\n", frame)
	// Output:
	// true
	// abcd
}

func ExampleRaw() {
	var channel bytes.Buffer
	f := framing.Raw(0).NewFramer(&channel)

	_ = f.WriteFrame([]byte("hello"))
	frame, _ := f.ReadFrame()
	fmt.Printf("%s\n", frame)
	// Output:
	// hello
}

func ExamplePrefixed() {
	var channel bytes.Buffer
	f := framing.Prefixed(2, framing.Enclosed(framing.Byte('<'), framing.Byte('>'))).NewFramer(&channel)

	_ = f.WriteFrame([]byte("01hello"))
	fmt.Printf("%s\n", channel.String())

	frame, _ := f.ReadFrame()
	fmt.Printf("%s\n", frame)
	// Output:
	// 01<hello>
	// 01hello
}

func ExampleObserve() {
	var channel bytes.Buffer
	f := framing.Observe(framing.LengthPrefix(framing.Uint8), framing.Dump(os.Stdout)).NewFramer(&channel)

	_ = f.WriteFrame([]byte("hi"))
	_, _ = f.ReadFrame()
	// Output:
	// >> 2 bytes
	// 00000000  68 69                                             |hi|
	// << 2 bytes
	// 00000000  68 69                                             |hi|
}
