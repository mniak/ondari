// Package serial opens channels over serial ports.
//
// It lives in its own module so the ondari module keeps no dependencies.
//
// [Dial] opens a port and returns an ondari client, and [Serve] answers
// requests arriving on a port:
//
//	client, err := serial.Dial(ctx, "/dev/ttyUSB0", protocol, serial.Baud(115200))
//	err := serial.Serve(ctx, "/dev/ttyUSB0", handler, protocol, serial.Baud(115200))
//
// A [Port] implements ondari.Opener, so ondari.WithReconnect reopens the port
// when the device goes away. Serve uses ondari.Single, so it keeps retrying
// until the device comes back.
package serial

import (
	"context"
	"io"

	"github.com/mniak/ondari"
	bugst "go.bug.st/serial"
)

// DefaultBaudRate is the speed used unless [Baud] says otherwise.
const DefaultBaudRate = 9600

// Parity is the parity bit mode.
type Parity = bugst.Parity

// Parity modes.
const (
	NoParity    = bugst.NoParity
	OddParity   = bugst.OddParity
	EvenParity  = bugst.EvenParity
	MarkParity  = bugst.MarkParity
	SpaceParity = bugst.SpaceParity
)

// StopBits is the number of stop bits.
type StopBits = bugst.StopBits

// Stop bit counts.
const (
	OneStopBit           = bugst.OneStopBit
	OnePointFiveStopBits = bugst.OnePointFiveStopBits
	TwoStopBits          = bugst.TwoStopBits
)

// Option configures how a port is opened. The defaults are
// [DefaultBaudRate], 8 data bits, no parity and one stop bit.
//
// An Option is both an ondari.ClientOption and an ondari.ServeOption, so it
// is given to [Dial] and [Serve] among the options of the client or server.
type Option struct {
	ondari.ClientExtension
	ondari.ServeExtension
	apply func(*bugst.Mode)
}

// Baud sets the speed in bits per second.
func Baud(rate int) Option { return Option{apply: func(m *bugst.Mode) { m.BaudRate = rate }} }

// DataBits sets the number of data bits, usually 7 or 8.
func DataBits(n int) Option { return Option{apply: func(m *bugst.Mode) { m.DataBits = n }} }

// WithParity sets the parity mode.
func WithParity(p Parity) Option { return Option{apply: func(m *bugst.Mode) { m.Parity = p }} }

// WithStopBits sets the number of stop bits.
func WithStopBits(s StopBits) Option { return Option{apply: func(m *bugst.Mode) { m.StopBits = s }} }

func mode(opts []Option) *bugst.Mode {
	m := &bugst.Mode{BaudRate: DefaultBaudRate, DataBits: 8, Parity: NoParity, StopBits: OneStopBit}
	for _, opt := range opts {
		opt.apply(m)
	}
	return m
}

// Open opens the serial port name, such as "/dev/ttyUSB0" or "COM3", and
// returns it as a channel. Closing the channel unblocks a pending read. ctx
// is only checked before opening.
func Open(ctx context.Context, name string, opts ...Option) (io.ReadWriteCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	port, err := bugst.Open(name, mode(opts))
	if err != nil {
		return nil, err
	}
	return port, nil
}

// Port is a serial port to open. It implements ondari.Opener, opening the
// port again on every call.
type Port struct {
	Name    string
	Options []Option
}

// NewPort returns a [Port] for name with opts.
func NewPort(name string, opts ...Option) *Port {
	return &Port{Name: name, Options: opts}
}

// Open opens the port. With it, a Port implements ondari.Opener.
func (p *Port) Open(ctx context.Context) (io.ReadWriteCloser, error) {
	return Open(ctx, p.Name, p.Options...)
}

// Dial opens the port name and returns a client that speaks protocol over
// it. opts mixes the options of the client with the [Option] values of
// this package. It is ondari.Connect with a [Port].
func Dial(ctx context.Context, name string, protocol ondari.Protocol, opts ...ondari.ClientOption) (*ondari.Client, error) {
	portOpts, clientOpts := ondari.SplitClientOptions[Option](opts)
	return ondari.Connect(ctx, NewPort(name, portOpts...), protocol, clientOpts...)
}

// Serve answers requests arriving on the port name with handler, speaking
// protocol, until ctx ends. It is ondari.Serve with ondari.Single, so the
// port is reopened whenever it fails or closes.
func Serve(ctx context.Context, name string, handler ondari.Handler, protocol ondari.Protocol, opts ...ondari.ServeOption) error {
	portOpts, serveOpts := ondari.SplitServeOptions[Option](opts)
	return ondari.Serve(ctx, ondari.Single(NewPort(name, portOpts...)), handler, protocol, serveOpts...)
}

// Ports lists the serial ports present on the system.
func Ports() ([]string, error) {
	return bugst.GetPortsList()
}
