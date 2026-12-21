package ondari

import (
	"errors"

	"github.com/mniak/ondari/framing"
	"github.com/mniak/ondari/mux"
)

// Protocol is what both ends of a channel must agree on to understand each
// other: how messages are delimited and how responses are matched to
// requests. Create one with [NewProtocol] and give the same value to the
// client and to the server. The zero value is not usable.
type Protocol struct {
	framing framing.Factory
	mux     mux.Strategy
}

// NewProtocol returns the protocol that delimits messages with f and matches
// responses to requests with m, such as [mux.Sequential] for one request at a
// time or [mux.TagPrefix] for many at once. [NewClient], [Connect], [Serve]
// and [ServeConn] fail if f or m is nil.
func NewProtocol(f framing.Factory, m mux.Strategy) Protocol {
	return Protocol{framing: f, mux: m}
}

// Framing returns how messages are delimited.
func (p Protocol) Framing() framing.Factory { return p.framing }

// Mux returns how responses are matched to requests.
func (p Protocol) Mux() mux.Strategy { return p.mux }

func (p Protocol) validate() error {
	if p.framing == nil || p.mux == nil {
		return errInvalidSetup
	}
	return nil
}

var errInvalidSetup = errors.New("ondari: protocol needs a framing and a mux")
