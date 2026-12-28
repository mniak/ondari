// Command ondari-repl connects to a server and sends every typed line as a
// request, showing the response.
package main

import (
	"context"
	"fmt"
	"maps"
	"os"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"github.com/mniak/ondari"
	"github.com/spf13/cobra"
)

// version is set when building a release.
var version string

func main() {
	if err := NewCommand().ExecuteContext(context.Background()); err != nil {
		os.Exit(1)
	}
}

// Version returns the version of the command: the one set when building a
// release, or else the version of the module it was installed from.
func Version() string {
	if version != "" {
		return version
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		return info.Main.Version
	}
	return "(unknown)"
}

// transportFlags lists the flags that only apply to some transports.
var transportFlags = map[string][]string{
	"dial-timeout":    {TransportTCP, TransportTLS, TransportUnix},
	"tls-ca":          {TransportTLS},
	"tls-cert":        {TransportTLS},
	"tls-key":         {TransportTLS},
	"tls-server-name": {TransportTLS},
	"tls-insecure":    {TransportTLS},
	"tls-min":         {TransportTLS},
	"baud":            {TransportSerial},
	"data-bits":       {TransportSerial},
	"parity":          {TransportSerial},
	"stop-bits":       {TransportSerial},
	"header":          {TransportWebSocket},
	"subprotocol":     {TransportWebSocket},
}

// NewCommand returns the root command.
func NewCommand() *cobra.Command {
	var (
		target    TargetFlag
		framing   FramingFlag
		muxFlag   = NewMuxFlag()
		transport TransportOptions
		cfg       Config
	)
	cmd := &cobra.Command{
		Use:   "ondari-repl --target TARGET --framing FRAMING",
		Short: "Send typed lines as requests and show the responses",
		Long: `Connects to TARGET and shows a "> " prompt. Every line typed is sent as a
request, framed with FRAMING, and its response is shown after "< ".

Targets:
  tcp:HOST:PORT        TCP
  tls:HOST:PORT        TCP with TLS
  unix:PATH            Unix socket
  serial:DEVICE        serial port
  ws://HOST/PATH       WebSocket (also wss://)
  exec:'CMD ARGS...'   subprocess, talking through its stdin and stdout

Framings:
  lp1                  1-byte length prefix (no byte order)
  lp2be                2-byte big-endian length prefix
  lp2le                2-byte little-endian length prefix
  line, crlf           terminated by \n or \r\n
  stx-etx              enclosed by 0x02 and 0x03
  term:SEQ             terminated by SEQ
  enclosed:START,END   enclosed by START and END
  fixed:N              exactly N bytes
  raw                  whatever each read returns

SEQ, START and END accept the escapes \n, \r, \t, \\, \, and \xHH.`,
		Version: Version(),
		Args:    cobra.NoArgs,
		PreRunE: func(cmd *cobra.Command, args []string) error {
			if err := cmd.ValidateRequiredFlags(); err != nil {
				return err
			}
			if err := cmd.ValidateFlagGroups(); err != nil {
				return err
			}
			for _, name := range slices.Sorted(maps.Keys(transportFlags)) {
				transports := transportFlags[name]
				if cmd.Flags().Changed(name) && !slices.Contains(transports, target.Transport) {
					return fmt.Errorf("--%s only applies to the %s transports", name, strings.Join(transports, ", "))
				}
			}
			transport.Stderr = cmd.ErrOrStderr()
			opener, err := target.Opener(transport)
			if err != nil {
				return err
			}
			cfg.Opener = opener
			cfg.Protocol = ondari.NewProtocol(framing.Factory, muxFlag.Strategy)
			return nil
		},
		Run: func(cmd *cobra.Command, args []string) {
			cobra.CheckErr(RunREPL(cmd.Context(), cmd.InOrStdin(), cmd.OutOrStdout(), cfg))
		},
	}

	flags := cmd.Flags()
	flags.Var(&target, "target", "where to connect, such as tcp:HOST:PORT")
	flags.Var(&framing, "framing", "how messages are delimited, such as lp2be or lp2le")
	flags.Var(muxFlag, "mux", "how responses are matched to requests: sequential or tag:N")
	flags.BoolVar(&cfg.Hex, "hex", false, "type requests and show responses in hex")
	flags.DurationVar(&cfg.Timeout, "timeout", 30*time.Second, "how long to wait for each response, 0 for no limit")
	flags.BoolVar(&cfg.Reconnect, "reconnect", false, "open the connection again when it breaks")
	flags.DurationVar(&transport.DialTimeout, "dial-timeout", 10*time.Second, "how long to wait for the connection")
	flags.StringArrayVar(&transport.TLSCA, "tls-ca", nil, "PEM file with certificates to trust, repeatable")
	flags.StringVar(&transport.TLSCert, "tls-cert", "", "PEM file with the client certificate")
	flags.StringVar(&transport.TLSKey, "tls-key", "", "PEM file with the client key")
	flags.StringVar(&transport.TLSServerName, "tls-server-name", "", "name expected in the server certificate")
	flags.BoolVar(&transport.TLSInsecure, "tls-insecure", false, "skip the verification of the server certificate")
	flags.StringVar(&transport.TLSMin, "tls-min", "", "lowest TLS version: 1.2 or 1.3")
	flags.IntVar(&transport.Baud, "baud", 9600, "serial speed in bits per second")
	flags.IntVar(&transport.DataBits, "data-bits", 8, "serial data bits")
	flags.StringVar(&transport.Parity, "parity", "none", "serial parity: none, odd, even, mark or space")
	flags.StringVar(&transport.StopBits, "stop-bits", "1", "serial stop bits: 1, 1.5 or 2")
	flags.StringArrayVar(&transport.Headers, "header", nil, "WebSocket handshake header as 'Name: value', repeatable")
	flags.StringArrayVar(&transport.Subprotocols, "subprotocol", nil, "WebSocket subprotocol, repeatable")

	_ = cmd.MarkFlagRequired("target")
	_ = cmd.MarkFlagRequired("framing")
	cmd.MarkFlagsRequiredTogether("tls-cert", "tls-key")
	_ = cmd.RegisterFlagCompletionFunc("framing", func(*cobra.Command, []string, string) ([]string, cobra.ShellCompDirective) {
		return FramingNames, cobra.ShellCompDirectiveNoSpace | cobra.ShellCompDirectiveNoFileComp
	})
	_ = cmd.RegisterFlagCompletionFunc("mux", cobra.FixedCompletions([]string{"sequential", "tag:"}, cobra.ShellCompDirectiveNoSpace))
	_ = cmd.RegisterFlagCompletionFunc("tls-min", cobra.FixedCompletions([]string{"1.2", "1.3"}, cobra.ShellCompDirectiveNoFileComp))
	_ = cmd.RegisterFlagCompletionFunc("parity", cobra.FixedCompletions([]string{"none", "odd", "even", "mark", "space"}, cobra.ShellCompDirectiveNoFileComp))
	_ = cmd.RegisterFlagCompletionFunc("stop-bits", cobra.FixedCompletions([]string{"1", "1.5", "2"}, cobra.ShellCompDirectiveNoFileComp))
	return cmd
}
