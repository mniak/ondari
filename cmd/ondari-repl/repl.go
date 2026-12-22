package main

import (
	"bufio"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/ergochat/readline"
	"github.com/mniak/ondari"
	"github.com/mniak/ondari/framing"
	"golang.org/x/term"
)

const (
	PromptRequest  = "> "
	PromptResponse = "< "
	PromptError    = "! "
)

// ErrInvalidHex is returned for lines that are not valid hex in hex mode.
var ErrInvalidHex = errors.New("invalid hex")

// Config is what [RunREPL] needs to connect and talk.
type Config struct {
	Opener    ondari.Opener
	Protocol  ondari.Protocol
	Hex       bool
	Timeout   time.Duration
	Reconnect bool
}

// LineReader reads the lines typed by the user.
type LineReader interface {
	// ReadLine reads a line, offering text already typed for editing.
	ReadLine(text string) (string, error)
	AddHistory(line string)
	// Status returns where to write messages that are not responses.
	Status() io.Writer
	Close() error
}

// RunREPL connects with cfg and sends every line read from in, writing the
// responses to out, until in ends.
func RunREPL(ctx context.Context, in io.Reader, out io.Writer, cfg Config) error {
	reader, err := NewLineReader(in, out)
	if err != nil {
		return err
	}
	defer reader.Close()

	opts := []ondari.ClientOption{
		ondari.WithLogger(slog.New(slog.NewTextHandler(reader.Status(), &slog.HandlerOptions{Level: slog.LevelInfo}))),
	}
	if cfg.Timeout > 0 {
		opts = append(opts, ondari.WithRequestTimeout(cfg.Timeout))
	}
	if cfg.Reconnect {
		opts = append(opts, ondari.WithReconnect(ondari.ExponentialBackoff(100*time.Millisecond, 5*time.Second)))
	}
	client, err := ondari.Connect(ctx, cfg.Opener, cfg.Protocol, opts...)
	if err != nil {
		return err
	}
	defer client.Close()

	return Loop(ctx, reader, out, client, cfg)
}

// Sender sends a request and returns its response.
type Sender interface {
	Send(ctx context.Context, request []byte) ([]byte, error)
	Err() error
}

// Loop reads lines from reader, sends them through client and writes the
// responses to out.
func Loop(ctx context.Context, reader LineReader, out io.Writer, client Sender, cfg Config) error {
	var interrupts chan os.Signal
	if _, ok := reader.(*terminalReader); ok {
		interrupts = make(chan os.Signal, 1)
		signal.Notify(interrupts, os.Interrupt)
		defer signal.Stop(interrupts)
	}
	var pending, last string
	interrupted := false
	addHistory := func(line string) {
		if line != last {
			reader.AddHistory(line)
			last = line
		}
	}
	for {
		line, err := reader.ReadLine(pending)
		pending = ""
		if errors.Is(err, readline.ErrInterrupt) {
			if line != "" {
				interrupted = false
				continue
			}
			if interrupted {
				return nil
			}
			interrupted = true
			fmt.Fprintln(out, "(press Ctrl-C again or Ctrl-D to exit)")
			continue
		}
		interrupted = false
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if strings.TrimSpace(line) == "" {
			continue
		}

		payload, err := EncodeLine(line, cfg.Hex)
		if err != nil {
			fmt.Fprintf(out, "%s%v\n", PromptError, err)
			pending = line
			continue
		}

		response, err := send(ctx, client, payload, interrupts)
		if err != nil {
			fmt.Fprintf(out, "%s%v\n", PromptError, err)
			if KeepLine(err) {
				pending = line
				continue
			}
			addHistory(line)
			if ctx.Err() != nil {
				return nil
			}
			if !cfg.Reconnect && client.Err() != nil {
				return fmt.Errorf("connection lost: %w", client.Err())
			}
			continue
		}
		addHistory(line)
		fmt.Fprintf(out, "%s%s\n", PromptResponse, FormatResponse(response, cfg.Hex))
	}
}

// send sends payload, cancelling it on an interrupt. With interrupts nil, an
// interrupt outside of a send keeps its default behavior.
func send(ctx context.Context, client Sender, payload []byte, interrupts chan os.Signal) ([]byte, error) {
	if interrupts == nil {
		ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
		defer stop()
		return client.Send(ctx, payload)
	}
	select {
	case <-interrupts:
	default:
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-interrupts:
			cancel()
		case <-done:
		}
	}()
	return client.Send(ctx, payload)
}

// KeepLine reports whether the line that failed with err should be offered
// again for editing, because nothing was sent.
func KeepLine(err error) bool {
	return errors.Is(err, framing.ErrRejected) || errors.Is(err, ErrInvalidHex)
}

// EncodeLine turns a typed line into a payload.
func EncodeLine(line string, hexMode bool) ([]byte, error) {
	if !hexMode {
		return []byte(line), nil
	}
	digits := strings.Join(strings.Fields(line), "")
	payload, err := hex.DecodeString(digits)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidHex, err)
	}
	return payload, nil
}

// FormatResponse turns a response into the text shown after the prompt.
func FormatResponse(response []byte, hexMode bool) string {
	if hexMode {
		return strings.ToUpper(hex.EncodeToString(response))
	}
	return string(response)
}

// NewLineReader returns a line editor with history when in is a terminal,
// and a plain line reader otherwise.
func NewLineReader(in io.Reader, out io.Writer) (LineReader, error) {
	if f, ok := in.(*os.File); ok && term.IsTerminal(int(f.Fd())) {
		r := &terminalReader{}
		rl, err := readline.NewFromConfig(&readline.Config{
			Prompt:                 PromptRequest,
			Stdin:                  f,
			Stdout:                 out,
			DisableAutoSaveHistory: true,
			Listener: func(line []rune, pos int, key rune) ([]rune, int, bool) {
				if key != 0 {
					r.typed = string(line)
				}
				return nil, 0, false
			},
		})
		if err != nil {
			return nil, err
		}
		r.rl = rl
		return r, nil
	}
	return &plainReader{scanner: bufio.NewScanner(in), out: out}, nil
}

type terminalReader struct {
	rl    *readline.Instance
	typed string
}

func (r *terminalReader) ReadLine(text string) (string, error) {
	r.typed = text
	line, err := r.rl.ReadLineWithDefault(text)
	if errors.Is(err, readline.ErrInterrupt) {
		return r.typed, err
	}
	return line, err
}

func (r *terminalReader) AddHistory(line string) { _ = r.rl.SaveToHistory(line) }

func (r *terminalReader) Status() io.Writer { return r.rl.Stderr() }

func (r *terminalReader) Close() error { return r.rl.Close() }

type plainReader struct {
	scanner *bufio.Scanner
	out     io.Writer
}

func (r *plainReader) ReadLine(string) (string, error) {
	fmt.Fprint(r.out, PromptRequest)
	if !r.scanner.Scan() {
		if err := r.scanner.Err(); err != nil {
			return "", err
		}
		fmt.Fprintln(r.out)
		return "", io.EOF
	}
	return strings.TrimSuffix(r.scanner.Text(), "\r"), nil
}

func (r *plainReader) AddHistory(string) {}

func (r *plainReader) Status() io.Writer { return os.Stderr }

func (r *plainReader) Close() error { return nil }
