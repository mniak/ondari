// Package mux correlates requests with responses over a framed byte channel.
//
// A mux sits between the framing layer, which splits the channel into
// frames, and the application or codec, which produces request payloads and
// consumes response payloads. It decides which response belongs to which
// request, and how many requests may be in flight at the same time.
//
// # Links, strategies, requesters and responders
//
// A [Link] bundles the pieces of one channel that a mux works with: the
// channel itself ([Link.Conn]), the [framing.Framer] that reads and writes
// whole frames on it, an optional logger and an optional limit on concurrent
// handlers.
//
// A [Strategy] is a plain, reusable value that describes how requests and
// responses are correlated. It builds one [Requester] for the client end of
// a link and one [Responder] for the server end. Both ends of a channel must
// use the same strategy. A strategy can be shared by any number of links at
// once.
//
// A [Requester] sends requests with [Requester.Send] and returns their
// responses. A [Responder] reads requests, passes each one to a [Handler] and
// writes the handler's response back, until the channel ends.
//
//	client, server := channel.Pipe()
//	frames := framing.LengthPrefix(framing.Uint16BE)
//
//	strategy := mux.TagPrefix(4)
//	responder, _ := strategy.Responder(mux.Link{Conn: server, Framer: frames(server)})
//	go responder.Serve(ctx, handler)
//
//	requester, _ := strategy.Requester(mux.Link{Conn: client, Framer: frames(client)})
//	defer requester.Close()
//	response, err := requester.Send(ctx, []byte("hello"))
//
// # Strategies
//
// [Sequential] keeps one request in flight. Callers of [Requester.Send] queue in
// arrival order, and a response is matched to the only outstanding request.
// The peer does not need to do anything special. It is the only strategy
// that works with framings that cannot separate back-to-back messages, such
// as [framing.Raw].
//
// [Pipelined] writes requests without waiting for earlier responses, up to a
// window, and matches responses by order. The peer must answer in the order
// it received the requests; the built-in responder does so while running
// handlers concurrently.
//
// [Tagged] attaches a tag to every message, the correlation id that ties a
// response to its request, so responses can
// arrive in any order and any number of requests can be in flight. A
// [Tagger] decides where the tag goes in a frame, and a [TagPool], created per
// requester by a [TagPoolFactory], hands out tags. The peer must copy
// the tag of each request into its response, which the built-in responder
// does. [TagPrefix] and [TagPrefixRandom] are shortcuts that put an n-byte tag
// in front of the payload:
//
//	mux.TagPrefix(n)       == mux.Tagged(mux.Prefix(n), mux.SequentialTags(n))
//	mux.TagPrefixRandom(n) == mux.Tagged(mux.Prefix(n), mux.RandomTags(n))
//
// The tag becomes part of the frame, so the framing must carry arbitrary
// bytes at the start of a frame. Tagged strategies do not work with
// [framing.KeepDelimiters], and with [framing.Fixed] the payload must be the
// frame size minus the tag size.
//
// # Tags
//
// A [TagPool] follows a simple lifecycle: [TagPool.Acquire] hands out a
// tag, then either [TagPool.Release] returns it (the response arrived, or the
// request was never written) or [TagPool.Abandon] reports that the caller gave
// up while a late response may still arrive. If that late response does
// arrive, [TagPool.Release] follows.
//
// [SequentialTags] counts upwards and wraps around, so an abandoned tag is only
// reached again after a full cycle and can be reused at once. [RandomTags]
// draws random tags, and keeps an abandoned tag reserved until its late
// response arrives, since a random draw could repeat it at any time.
// [Quarantine] wraps any tag pool factory and keeps abandoned tags out of use for a
// fixed duration, or until their late response arrives. When no free tag is
// found, [TagPool.Acquire] fails with [ErrTooManyInFlight].
//
// # Errors
//
// Every error returned by [Requester.Send] in this package says whether the
// request may have reached the peer:
//
//   - [ErrNotSent]: nothing was written. The requester was closed or broken,
//     the context ended first, the framing rejected the request
//     ([framing.ErrRejected]), or no tag was free
//     ([ErrTooManyInFlight]). Sending it again is safe.
//   - [ErrNoResponse]: the request was written, or writing it started, and no
//     response came, because the context ended or the channel broke. Sending
//     it again is only safe if the operation is idempotent.
//
// A request whose context ended while it waited for its turn to be written
// also matches [ErrChannelBusy]; the channel is not affected.
//
// The original cause is kept, so errors.Is also matches it, for example
// context.DeadlineExceeded, [ErrClosed] or [ErrBroken]. Custom strategies
// classify their own errors with [NotSent] and [NoResponse].
//
// Once a requester is unusable, [Requester.Err] reports why: [ErrClosed]
// after [Requester.Close], or an error wrapping [ErrBroken] after the
// channel failed. Later calls to [Requester.Send] fail with [ErrNotSent].
//
// When a request gives up on its context, [Sequential] discards the
// channel, since a late response would otherwise reach the next caller.
// [Pipelined] and the tagged strategies keep the channel and drop the late
// response when it arrives.
//
// # Concurrency
//
// Strategies are plain values that can be shared. [Requester.Send],
// [Requester.Err] and [Requester.Close] are safe to call from any number of
// goroutines, and Close may run while requests are in flight. Requesters
// and responders never call [framing.Framer.ReadFrame] or
// [framing.Framer.WriteFrame] concurrently with the same method, so a framer
// only needs to allow one read at the same time as one write.
//
// The channel must allow Read and Write at the same time, and its Close must
// unblock a pending Read or Write. A request is interrupted by its context
// by setting a deadline on the channel when it has a SetDeadline or
// SetWriteDeadline method, and otherwise by closing the channel.
//
// The responders of [Pipelined] and the tagged strategies call the
// [Handler] from several goroutines at once, so it must be safe for
// concurrent use. [Tagger] and [TagPool] implementations must be safe for
// concurrent use as well.
package mux
