package channel_test

import (
	"context"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/mniak/ondari/channel"
)

func ExamplePipe() {
	a, b := channel.Pipe()
	defer a.Close()
	defer b.Close()

	a.Write([]byte("hello"))
	buf := make([]byte, 16)
	n, _ := b.Read(buf)
	fmt.Printf("%s\n", buf[:n])
	// Output: hello
}

func ExampleEnd_SetReadDeadline() {
	a, b := channel.Pipe()
	defer a.Close()
	defer b.Close()

	b.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
	_, err := b.Read(make([]byte, 1))
	fmt.Println(err == os.ErrDeadlineExceeded)
	// Output: true
}

func ExampleEnd_Close() {
	a, b := channel.Pipe()
	a.Write([]byte("bye"))
	a.Close()

	data, err := io.ReadAll(b)
	fmt.Printf("%s %v\n", data, err)
	// Output: bye <nil>
}

func ExampleListen() {
	ln := channel.Listen()
	defer ln.Close()

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		io.Copy(conn, conn)
	}()

	conn, err := ln.Dial(context.Background())
	if err != nil {
		fmt.Println(err)
		return
	}
	defer conn.Close()
	conn.Write([]byte("ping"))
	buf := make([]byte, 4)
	io.ReadFull(conn, buf)
	fmt.Printf("%s\n", buf)
	// Output: ping
}

func ExampleListener_Close() {
	ln := channel.Listen()
	ln.Close()

	_, err := ln.Dial(context.Background())
	fmt.Println(err)
	// Output: channel: listener closed
}

func ExampleTrace() {
	a, b := channel.Pipe()
	traced := channel.Trace(a, channel.TraceTo(os.Stdout))

	traced.Write([]byte("hi\n"))
	b.Write([]byte{0x01, 0x02})
	traced.Read(make([]byte, 8))
	traced.Close()
	// Output:
	// sent 3 bytes
	//   hex:  68690a
	//   text: "hi\n"
	// received 2 bytes
	//   hex:  0102
	//   text: "\x01\x02"
	// closed 0 bytes
}
