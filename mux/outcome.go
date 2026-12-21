package mux

import "errors"

var (
	ErrNotSent    = errors.New("mux: request not sent")
	ErrNoResponse = errors.New("mux: request may have been sent but got no response")
)

type outcomeError struct {
	kind error
	err  error
}

func (e *outcomeError) Error() string   { return e.err.Error() }
func (e *outcomeError) Unwrap() []error { return []error{e.kind, e.err} }

func NotSent(err error) error {
	return classify(ErrNotSent, err)
}

func NoResponse(err error) error {
	return classify(ErrNoResponse, err)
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
