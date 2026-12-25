# Server-pushed streams

A client can open a stream on its connection. The node it reaches keeps
sending frames until the stream ends. This is what kv watches build on
([KV revisions and transactions](kv-revisions.md), "Plan").

## Protocol

- **Opening.** The client sends a `TCommandRequest` with the flag `EStream`
  and no other flag. Its data is for the application, and its cookie names the
  stream.
- **Frames.** Every frame is a `TCommandResponse` with that cookie. Frames
  carry `ErrorCode` `Success` until the last one. The last frame has
  `StreamEnded` for a normal end, or another error code when the stream
  failed. Data and the index are the application's.
- **More requests.** A later `EStream` request with the cookie of a stream
  still open on the same connection goes to that stream, for example to cancel
  it. A cookie whose stream has ended opens a new one. The same cookie on
  another connection is a different stream.
- **Where it's answered.** The node the client reaches answers, whatever its
  role. Stream requests are never forwarded to the leader.
- **Connections.** A connection can carry several streams, interleaved with
  ordinary requests and their replies. The client tells them apart by cookie.

Requests and answers:

| Situation | Answer |
|---|---|
| The application does not serve streams | one frame, `Unsupported` |
| `MaxStreams` (4096) streams already open, over every connection | one frame, `Overloaded` |
| The application rejects the request (`TMessageError`) | the last frame, `ApplicationRejected`, with the error text |
| `EStream` with another flag | the connection is closed, as for other malformed requests |

## Application interface

An `IRsm` that also derives from `IStreamingRsm` (`miniraft/raft.h`) serves
streams. `TRequestProcessor` calls it on the thread that applies entries:

- **`OnStreamRequest(request, stream, opened)`.** Called for every `EStream`
  request. `opened` is true when the request opened the stream. The
  application keeps the `TPushStream` to push frames from its later `Write`
  calls, or from anything else that runs on that thread.
- **`OnStreamClosed(stream)`.** The stream's connection closed while the
  stream was open. It is not called for a stream the application ended, or
  for one a failed `Push` closed.

`TPushStream` sends the frames:

- **`Push(data, index)`.** Sends a `Success` frame. It returns false once the
  stream is closed.
- **`End(error, data, index)`.** Sends the last frame and closes the stream.

## Slow clients

A stream never holds back the node. `Push` offers its frame to the
connection's bounded outbound queue
([outbound queue bounds](outbound-queue-bounds.md)). If the queue cannot take
the frame:

- the stream ends with `Overloaded` and the text `stream overflowed`;
- `Push` returns false;
- if even that last frame does not fit within the connection's reply bound,
  the connection is closed, which the client also notices.

The application decides what a client does next. For kv watches, the client
resumes from the last revision it saw.

## Lifetime

Streams do not count as pending requests: they are not admitted, and the
request timeout does not apply to them. A stream lives until the application
ends it, a `Push` fails, or its connection closes. Streams the application
still holds after its `TRequestProcessor` is destroyed stay closed and never
call back.

## Tests

- **`test/test_streams.cpp`:**
  - frames carry the cookie up to the last one;
  - a request with an open stream's cookie reaches that stream;
  - closing a connection closes only its streams and tells the application;
  - a full connection ends the stream with `Overloaded`;
  - rejected, unsupported and excess streams get one frame each;
  - streams held past the processor stay closed.
- **`ReadWrite.server_pushes_stream_frames_and_closes_streams_with_their_connection`
  (`test/test_read_write.cpp`):** a real server over a socket.
  - 101 frames pushed from the Raft worker arrive in order, followed by
    `StreamEnded`;
  - a second client's disconnect closes its stream on the server.
- **Mutation check:** dropping the cleanup on disconnect fails both tests.
