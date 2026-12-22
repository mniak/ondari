package main

import (
	cryptotls "crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os/exec"
	"strings"
	"time"

	"github.com/kballard/go-shellquote"
	"github.com/mniak/ondari"
	"github.com/mniak/ondari/transport/serial"
	"github.com/mniak/ondari/transport/stdio"
	"github.com/mniak/ondari/transport/tcp"
	"github.com/mniak/ondari/transport/unix"
	"github.com/mniak/ondari/transport/websocket"
)

// Transport names, as written before the colon in --target.
const (
	TransportTCP       = "tcp"
	TransportTLS       = "tls"
	TransportUnix      = "unix"
	TransportSerial    = "serial"
	TransportWebSocket = "ws"
	TransportExec      = "exec"
)

// Target is a parsed --target value.
type Target struct {
	Transport string
	Address   string
	Args      []string
}

// TargetFlag is the value of --target.
type TargetFlag struct {
	value string
	Target
}

func (t *TargetFlag) String() string { return t.value }

func (t *TargetFlag) Type() string { return "target" }

func (t *TargetFlag) Set(s string) error {
	target, err := ParseTarget(s)
	if err != nil {
		return err
	}
	t.value = s
	t.Target = target
	return nil
}

// ParseTarget parses a --target value such as tcp:host:port, tls:host:port,
// unix:/path, serial:/dev/tty, ws://host/path, wss://host/path or
// exec:'cmd args'.
func ParseTarget(s string) (Target, error) {
	if strings.HasPrefix(s, "ws://") || strings.HasPrefix(s, "wss://") {
		u, err := url.Parse(s)
		if err != nil {
			return Target{}, fmt.Errorf("target %q: %w", s, err)
		}
		if u.Host == "" {
			return Target{}, fmt.Errorf("target %q: missing host", s)
		}
		return Target{Transport: TransportWebSocket, Address: s}, nil
	}
	transport, address, found := strings.Cut(s, ":")
	if !found {
		return Target{}, fmt.Errorf("target %q: expected TRANSPORT:ADDRESS, with transport tcp, tls, unix, serial or exec, or a ws:// or wss:// URL", s)
	}
	switch transport {
	case TransportTCP, TransportTLS:
		if _, _, err := net.SplitHostPort(address); err != nil {
			return Target{}, fmt.Errorf("target %q: %w", s, err)
		}
	case TransportUnix, TransportSerial:
		if address == "" {
			return Target{}, fmt.Errorf("target %q: empty path", s)
		}
	case TransportExec:
		words, err := shellquote.Split(address)
		if err != nil {
			return Target{}, fmt.Errorf("target %q: %w", s, err)
		}
		if len(words) == 0 {
			return Target{}, fmt.Errorf("target %q: missing command", s)
		}
		return Target{Transport: transport, Address: words[0], Args: words[1:]}, nil
	default:
		return Target{}, fmt.Errorf("target %q: unknown transport %q, expected tcp, tls, unix, serial, exec, ws:// or wss://", s, transport)
	}
	return Target{Transport: transport, Address: address}, nil
}

// TransportOptions holds the flags that configure a transport.
type TransportOptions struct {
	DialTimeout   time.Duration
	TLSCA         []string
	TLSCert       string
	TLSKey        string
	TLSServerName string
	TLSInsecure   bool
	TLSMin        string
	Baud          int
	DataBits      int
	Parity        string
	StopBits      string
	Headers       []string
	Subprotocols  []string
	Stderr        io.Writer
}

// Opener returns the opener for the target, configured by opts.
func (t Target) Opener(opts TransportOptions) (ondari.Opener, error) {
	switch t.Transport {
	case TransportTCP:
		return tcp.NewDialer(t.Address, tcp.WithTimeout(opts.DialTimeout)), nil
	case TransportTLS:
		tlsOpts, err := opts.tls()
		if err != nil {
			return nil, err
		}
		return tcp.NewDialer(t.Address, tcp.WithTimeout(opts.DialTimeout), tcp.WithTLS(tlsOpts...)), nil
	case TransportUnix:
		return unix.NewDialer(t.Address, unix.WithTimeout(opts.DialTimeout)), nil
	case TransportSerial:
		serialOpts, err := opts.serial()
		if err != nil {
			return nil, err
		}
		return serial.NewPort(t.Address, serialOpts...), nil
	case TransportWebSocket:
		wsOpts, err := opts.websocket()
		if err != nil {
			return nil, err
		}
		return websocket.NewDialer(t.Address, wsOpts...), nil
	case TransportExec:
		path, err := exec.LookPath(t.Address)
		if err != nil {
			return nil, err
		}
		command := stdio.NewCommand(path, t.Args...)
		command.Stderr = opts.Stderr
		return command, nil
	}
	return nil, fmt.Errorf("unknown transport %q", t.Transport)
}

func (o TransportOptions) tls() ([]tcp.ClientTLSOption, error) {
	var opts []tcp.ClientTLSOption
	if len(o.TLSCA) > 0 {
		opts = append(opts, tcp.TrustFiles(o.TLSCA...))
	}
	if (o.TLSCert == "") != (o.TLSKey == "") {
		return nil, errors.New("--tls-cert and --tls-key must be given together")
	}
	if o.TLSCert != "" {
		opts = append(opts, tcp.ClientCertificateFiles(o.TLSCert, o.TLSKey))
	}
	if o.TLSServerName != "" {
		opts = append(opts, tcp.ServerName(o.TLSServerName))
	}
	if o.TLSInsecure {
		opts = append(opts, tcp.SkipVerify())
	}
	switch o.TLSMin {
	case "":
	case "1.2":
		opts = append(opts, tcp.MinVersion(cryptotls.VersionTLS12))
	case "1.3":
		opts = append(opts, tcp.MinVersion(cryptotls.VersionTLS13))
	default:
		return nil, fmt.Errorf("invalid --tls-min %q, expected 1.2 or 1.3", o.TLSMin)
	}
	return opts, nil
}

func (o TransportOptions) serial() ([]serial.Option, error) {
	if o.Baud < 1 {
		return nil, fmt.Errorf("invalid --baud %d", o.Baud)
	}
	if o.DataBits < 5 || o.DataBits > 8 {
		return nil, fmt.Errorf("invalid --data-bits %d, expected 5 to 8", o.DataBits)
	}
	opts := []serial.Option{serial.Baud(o.Baud), serial.DataBits(o.DataBits)}
	switch o.Parity {
	case "none":
		opts = append(opts, serial.WithParity(serial.NoParity))
	case "odd":
		opts = append(opts, serial.WithParity(serial.OddParity))
	case "even":
		opts = append(opts, serial.WithParity(serial.EvenParity))
	case "mark":
		opts = append(opts, serial.WithParity(serial.MarkParity))
	case "space":
		opts = append(opts, serial.WithParity(serial.SpaceParity))
	default:
		return nil, fmt.Errorf("invalid --parity %q, expected none, odd, even, mark or space", o.Parity)
	}
	switch o.StopBits {
	case "1":
		opts = append(opts, serial.WithStopBits(serial.OneStopBit))
	case "1.5":
		opts = append(opts, serial.WithStopBits(serial.OnePointFiveStopBits))
	case "2":
		opts = append(opts, serial.WithStopBits(serial.TwoStopBits))
	default:
		return nil, fmt.Errorf("invalid --stop-bits %q, expected 1, 1.5 or 2", o.StopBits)
	}
	return opts, nil
}

func (o TransportOptions) websocket() ([]websocket.Option, error) {
	var opts []websocket.Option
	if len(o.Headers) > 0 {
		header := http.Header{}
		for _, h := range o.Headers {
			name, value, found := strings.Cut(h, ":")
			name = strings.TrimSpace(name)
			if !found || name == "" {
				return nil, fmt.Errorf("invalid --header %q, expected 'Name: value'", h)
			}
			header.Add(name, strings.TrimSpace(value))
		}
		opts = append(opts, websocket.WithHeader(header))
	}
	if len(o.Subprotocols) > 0 {
		opts = append(opts, websocket.WithSubprotocols(o.Subprotocols...))
	}
	return opts, nil
}
