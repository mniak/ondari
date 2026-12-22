package mux

import "errors"

var (
	// ErrNotSent is matched by errors of requests that were never written
	// to the channel, so the peer never saw them and sending them again is
	// safe.
	ErrNotSent = errors.New("mux: request not sent")

	// ErrNoResponse is matched by errors of requests that were written, or
	// whose writing started, but got no response. The peer may have acted
	// on them, so sending them again is only safe for idempotent
	// operations.
	ErrNoResponse = errors.New("mux: request may have been sent but got no response")

	// ErrChannelBusy is matched by errors of requests whose context ended
	// while they waited for their turn to be written, because the channel
	// was busy with other requests of the same requester. It says nothing
	// about the peer. These errors also match [ErrNotSent] and the error of
	// the context, and leave the channel untouched. A request that found
	// the channel free never matches it.
	ErrChannelBusy = errors.New("mux: channel busy, request gave up waiting for its turn")
)

type outcomeError struct {
	kind error
	err  error
}

func (e *outcomeError) Error() string   { return e.err.Error() }
func (e *outcomeError) Unwrap() []error { return []error{e.kind, e.err} }

// NotSent marks err as a failure that happened before the request was
// written, so that errors.Is(err, [ErrNotSent]) holds. The result keeps
// err's message and still matches err. It returns nil for a nil err, and
// returns err unchanged if it already matches [ErrNotSent] or
// [ErrNoResponse].
func NotSent(err error) error {
	return classify(ErrNotSent, err)
}

// NoResponse marks err as a failure that happened after the request was
// written, or while writing it, so that errors.Is(err, [ErrNoResponse])
// holds. The result keeps err's message and still matches err. It returns
// nil for a nil err, and returns err unchanged if it already matches
// [ErrNotSent] or [ErrNoResponse].
func NoResponse(err error) error {
	return classify(ErrNoResponse, err)
}

func busy(err error) error {
	return NotSent(&outcomeError{kind: ErrChannelBusy, err: err})
}

func classify(kind, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrNotSent) || errors.Is(err, ErrNoResponse) {
		return err
	}
	return &outcomeError{kind: kind, err: err}
}
