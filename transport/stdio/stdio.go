// Package stdio opens channels over standard input and output.
//
// A client talks to a subprocess through its stdin and stdout with [Dial],
// and a program serves the protocol on its own stdin and stdout with
// [Serve]:
//
//	client, err := stdio.Dial(ctx, stdio.NewCommand("./worker", "--quiet"), protocol)
//	err := stdio.Serve(ctx, handler, protocol)
//
// [Command] implements ondari.Opener, so ondari.WithReconnect starts the
// subprocess again when it exits. [Start] runs an *exec.Cmd prepared by the
// caller, and [Stdio] returns the standard streams of the current process as
// a channel.
package stdio

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/mniak/ondari"
)

// DefaultGracePeriod is how long [Process.Close] waits for the subprocess to
// exit after closing its stdin before killing it.
const DefaultGracePeriod = 5 * time.Second

// Process is a running subprocess used as a channel: writes go to its stdin
// and reads come from its stdout.
type Process struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.ReadCloser
	grace  time.Duration

	once sync.Once
	err  error
}

// Start starts cmd and returns it as a channel. cmd must not have Stdin or
// Stdout set; Stderr is left as the caller set it. The subprocess lives
// until [Process.Close], independently of ctx, which is only checked before
// starting.
func Start(ctx context.Context, cmd *exec.Cmd) (*Process, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return &Process{cmd: cmd, stdin: stdin, stdout: stdout, grace: DefaultGracePeriod}, nil
}

// Read reads from the stdout of the subprocess.
func (p *Process) Read(b []byte) (int, error) { return p.stdout.Read(b) }

// Write writes to the stdin of the subprocess.
func (p *Process) Write(b []byte) (int, error) { return p.stdin.Write(b) }

// Close closes the stdin of the subprocess and waits for it to exit,
// killing it if it is still running after the grace period. It returns the
// exit error of the subprocess, unless it was killed. Calling Close again
// returns the same result.
func (p *Process) Close() error {
	p.once.Do(func() {
		_ = p.stdin.Close()
		done := make(chan error, 1)
		go func() { done <- p.cmd.Wait() }()
		select {
		case p.err = <-done:
		case <-time.After(p.grace):
			_ = p.cmd.Process.Kill()
			<-done
		}
	})
	return p.err
}

// Command describes a subprocess to start. It implements ondari.Opener,
// starting a new subprocess on every call.
type Command struct {
	Name string
	Args []string
	// Dir is the working directory; empty means the current one.
	Dir string
	// Env is the environment; nil means the environment of this process.
	Env []string
	// Stderr receives the standard error of the subprocess; nil discards it.
	Stderr io.Writer
	// GracePeriod overrides [DefaultGracePeriod] when positive.
	GracePeriod time.Duration
}

// NewCommand returns a [Command] that runs name with args.
func NewCommand(name string, args ...string) *Command {
	return &Command{Name: name, Args: args}
}

// Open starts the subprocess and returns it as a channel, a *[Process].
func (c *Command) Open(ctx context.Context) (io.ReadWriteCloser, error) {
	cmd := exec.Command(c.Name, c.Args...)
	cmd.Dir = c.Dir
	cmd.Env = c.Env
	cmd.Stderr = c.Stderr
	p, err := Start(ctx, cmd)
	if err != nil {
		return nil, err
	}
	if c.GracePeriod > 0 {
		p.grace = c.GracePeriod
	}
	return p, nil
}

// Dial starts command and returns a client that speaks protocol over its
// stdin and stdout. It is ondari.Connect with command as the opener.
func Dial(ctx context.Context, command *Command, protocol ondari.ClientOption) (*ondari.Client, error) {
	if command == nil {
		return nil, errors.New("stdio: nil command")
	}
	var opts []ondari.ClientOption
	if protocol != nil {
		opts = append(opts, protocol)
	}
	return ondari.Connect(ctx, command, opts...)
}

type streams struct {
	in  io.ReadCloser
	out io.WriteCloser
}

func (s streams) Read(b []byte) (int, error)  { return s.in.Read(b) }
func (s streams) Write(b []byte) (int, error) { return s.out.Write(b) }

func (s streams) Close() error {
	return errors.Join(s.in.Close(), s.out.Close())
}

// Stdio returns the standard input and output of this process as a
// channel. Closing it closes both.
func Stdio() io.ReadWriteCloser {
	return streams{in: os.Stdin, out: os.Stdout}
}

// Serve serves handler, speaking protocol, on the standard input and output
// of this process until ctx ends or stdin is closed. It is ondari.ServeConn
// with [Stdio]. Nothing else may write to stdout while it runs.
func Serve(ctx context.Context, handler ondari.Handler, protocol ondari.ServeOption) error {
	var opts []ondari.ServeOption
	if protocol != nil {
		opts = append(opts, protocol)
	}
	return ondari.ServeConn(ctx, Stdio(), handler, opts...)
}
