// Package framing decides where each message starts and ends on a byte
// channel.
//
// A channel such as a TCP connection carries a stream of bytes with no
// message boundaries. A [Framer] turns that stream into discrete frames:
// [Framer.WriteFrame] adds the boundaries to a payload before writing it, and
// [Framer.ReadFrame] reads exactly one frame back and removes them. Framers
// are created per channel by a [Factory], so one configured value can be
// reused for every connection of a client or server.
//
// # Framers
//
// The package offers these factories:
//
//   - [LengthPrefix] writes a length header, then the payload. [Uint8],
//     [Uint16BE] and [Uint16LE] are built in; applications can implement
//     [Header] for wider or textual lengths.
//   - [Enclosed] writes a start delimiter, the payload and an end delimiter.
//     Anything read before the start delimiter is discarded.
//   - [Terminated] writes the payload followed by an end delimiter.
//   - [Fixed] reads and writes frames of exactly n bytes.
//   - [Raw] treats whatever a single read returned as a frame, and writes
//     payloads unchanged.
//   - [Prefixed] reads a fixed number of bytes and then a frame of another
//     framing, so that a value such as a correlation id can travel outside
//     the delimiters.
//   - [Observe] wraps any factory and reports every frame read or written to
//     one or more [Observer] functions, such as [Dump].
//
// Delimiters are byte sequences, built with [Byte], [Rune] (UTF-8 encoded) or
// [String].
//
// # Delimiter options
//
// [Enclosed] and [Terminated] accept [DelimiterOption] values:
//
//   - [KeepDelimiters]: frames read include the delimiters, and frames
//     written must already include them, otherwise they fail with
//     [ErrMissingDelimiters].
//   - [WithEscaping]: how a payload that contains the end delimiter is
//     handled. The default, [Reject], refuses it with [ErrDelimiterInPayload].
//     A custom [Escaping] reads the body through a [BodyReader], which
//     enforces the maximum size.
//   - [MaxSize] and [NoMaxSize]: the largest body accepted, counted as the
//     bytes between the delimiters on the wire after escaping. It defaults to
//     [DefaultMaxSize]. Bytes skipped before a start delimiter do not count
//     and are never kept in memory.
//
// For example:
//
//	f := framing.Enclosed(framing.Byte(0x02), framing.Byte(0x03),
//		framing.KeepDelimiters(),
//		framing.MaxSize(4096),
//	)
//
// # Framing and mux
//
// The framing is the outermost layer: the mux hands it complete messages,
// including any correlation id, and receives complete messages back. Ids are
// a mux concern and the framing does not interpret them. When a protocol
// puts the id before the delimiters, use [Prefixed] with a size that matches
// the id size of the mux; the two layers do not check each other.
//
// Framings that buffer reads must obtain their reader with [BufferedReader],
// so that compositions such as [Prefixed] share one buffer instead of losing
// bytes read ahead.
//
// # Errors
//
// A frame refused before anything was written to the channel fails with an
// error that wraps [ErrRejected], together with the specific cause, such as
// [ErrTooLarge], [ErrFrameTooLarge], [ErrDelimiterInPayload] or
// [ErrMissingDelimiters]. The channel stays usable after a rejection, and the
// mux relies on this to fail only the request involved. Any other write
// error may have left part of a frame on the channel.
//
// Reading a frame larger than the maximum size fails with [ErrFrameTooLarge]
// and leaves the channel unusable, since the rest of that frame is still on
// the wire. [ReadFrame] returns [io.EOF] when the channel ends cleanly between
// frames, and [io.ErrUnexpectedEOF] when it ends inside a frame.
//
// Invalid configuration, such as an empty delimiter or a non-positive size,
// is reported by every call to the created [Framer].
//
// # Concurrency
//
// Every framer in this package is safe for concurrent use: concurrent reads
// are serialized, concurrent writes are serialized, and one read may run at
// the same time as one write. Each frame is written with a single call to the
// underlying writer, so frames written concurrently never interleave.
//
// [ReadFrame]: Framer.ReadFrame
package framing
