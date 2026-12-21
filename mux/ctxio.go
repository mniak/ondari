package mux

import (
	"context"
	"fmt"
	"io"
	"time"
)

type deadliner interface {
	SetDeadline(time.Time) error
}

type writeDeadliner interface {
	SetWriteDeadline(time.Time) error
}

func bothDeadlines(c io.Closer) func(time.Time) error {
	if d, ok := c.(deadliner); ok {
		return d.SetDeadline
	}
	return nil
}

func writeDeadline(c io.Closer) func(time.Time) error {
	if d, ok := c.(writeDeadliner); ok {
		return d.SetWriteDeadline
	}
	return nil
}

func interruptible(ctx context.Context, channel io.Closer, setDeadline func(time.Time) error, op func() error) error {
	fired := make(chan struct{})
	var viaDeadline bool
	stop := context.AfterFunc(ctx, func() {
		defer close(fired)
		if setDeadline != nil && setDeadline(time.Unix(1, 0)) == nil {
			viaDeadline = true
			return
		}
		_ = channel.Close()
	})
	err := op()
	if !stop() {
		<-fired
		if viaDeadline {
			_ = setDeadline(time.Time{})
		}
		if err != nil {
			return fmt.Errorf("%w: %w", ctx.Err(), err)
		}
	}
	return err
}
