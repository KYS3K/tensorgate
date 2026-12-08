# Streaming protocol

One chat completion stream has two shapes in tensorgate. Clients get OpenAI-compatible SSE with JSON chunks over HTTP
([internal/gateway](internal/gateway)). Between services there is a protobuf contract,
[api/tensorgate/v1/completions.proto](api/tensorgate/v1/completions.proto), that carries the same stream in fewer bytes
and is meant to be served over gRPC. This file says what the contract is, how the two map to each other, and what happens to tool calls
and to a stream that is cut in the middle.

Protobuf is only the serialization. gRPC is protobuf over HTTP/2, and the `service` block of the `.proto` is what gRPC code is generated from.
The gateway serves the contract over gRPC next to the HTTP endpoint, see [Over gRPC](#over-grpc); the converter and its tests keep the two shapes equal, see [Keeping the two in sync](#keeping-the-two-in-sync).

## The contract

```
StreamChat(ChatRequest) returns (stream ChatEvent)

ChatEvent = Start | Delta | Finish        a stream is: Start, Delta*, Finish
Delta     = role | content | tool_call    a delta carries exactly one of them
```

A `Start` (id, model, created) is sent once. In the JSON these three are repeated in every chunk, and that repetition is most of the size.
A `Finish` has the reason: `STOP`, `LENGTH` or `TOOL_CALLS`. `Finish.usage` is in the contract but nothing fills it yet,
because the gateway's chunk structs have no usage.

### Mapping to the chunk JSON

| chunk JSON | event |
|---|---|
| `id`, `model`, `created` of the first chunk | `Start` (once per stream) |
| `choices[0].delta.role` | `Delta.role` |
| `choices[0].delta.content` | `Delta.content` |
| each item of `choices[0].delta.tool_calls` | one `Delta.tool_call` (`index`, `id`, `name`, `arguments`) |
| `choices[0].finish_reason` | `Finish.reason` |

A JSON chunk that carries several things (role and text, two tool calls) becomes several events, in that order, and the finish comes last.
The converter is [internal/gateway/protoconv.go](internal/gateway/protoconv.go).

It refuses what the contract can't carry instead of changing it silently: more than one choice, a `finish_reason` other
than the three above (`content_filter`), a tool call type other than `function`, a tool call index below 0 or past int32.

### Evolution rules

A field number is never reused or renumbered; a removed field goes to `reserved`. Readers skip fields they don't know and keep their
bytes, so a proxy doesn't strip a newer field. Enum zero is `*_UNSPECIFIED`, so a sender that forgot the reason doesn't look like a normal stop.
Hot fields (everything on the path of a token) have numbers 1-15: a tag takes one byte instead of two.
[api/tensorgate/v1/contract_test.go](api/tensorgate/v1/contract_test.go) checks these.

## Tool calls in a stream

The model asks for a function in pieces. The first fragment of a call has `index`, `id`, `name` and empty `arguments`;
every later one has only the `index` and the next piece of the arguments JSON. Several calls can go at once, and their
fragments are mixed:

```
{index:0, id:call_1, name:get_weather, arguments:""}
{index:1, id:call_2, name:get_time,    arguments:""}
{index:0, arguments:"{\"city\":"}
{index:1, arguments:"{\"tz\":\"UT"}
{index:0, arguments:"\"Kyiv\"}"}
{index:1, arguments:"C\"}"}
finish_reason: tool_calls
```

What follows from it:

- **The gateway doesn't merge anything.** It forwards each fragment as it came, in order. The load balancer doesn't parse SSE at all.
- **A client merges by `index`, not by `id`.** Later fragments have no `id`.
  [internal/toolcall](internal/toolcall) is that merge: `id` and `name` are taken once, the arguments are appended byte for byte
  (a piece can end inside an escape sequence), and `Complete` means a name and arguments that are a valid JSON object.
  Empty arguments are not complete: a call cut before its first argument byte must not pass for a call without arguments.
  Neither is `12`: valid JSON, but the start of a number that may go on.
- **Arguments are not valid JSON until the last piece.** Nobody should parse a call before `Complete`.

### A stream cut in the middle of the arguments

If the backend dies after some fragments, the client has calls that are not finished. The gateway's behavior, each point checked by a test
([internal/lb/toolcalls_test.go](internal/lb/toolcalls_test.go)):

- The fragments sent before the cut reach the client unchanged.
- **No retry.** Retries only happen before the first byte; after it the client already has part of the answer, and a second attempt
  would produce a different one.
- **No made-up ending.** No `finish_reason`, no `[DONE]`. The client sees a broken stream (an unexpected EOF), not a finished one.
- The request is counted as class `aborted` in `tensorgate_lb_requests_total`, not `2xx`, even though the status was 200.

A client must treat `[DONE]` or a `finish_reason` as the end of a stream, and an EOF without them as an error. A call that is not `Complete` must not be run, and `Complete` alone is not the end: calls are run after `finish_reason: tool_calls`.

### Mock backend

`mockupstream` and the gateway's mock completions take two more headers for tool calling streams (`ToolMock` in
[internal/gateway/toolmock.go](internal/gateway/toolmock.go)):

| header | |
|---|---|
| `X-Mock-Tool-Calls: N` | 1..8 calls at once, fragments mixed. The stream has no text, only role, fragments and `finish_reason: tool_calls`. `X-Mock-Tokens` does not apply. Needs `stream: true` |
| `X-Mock-Cut-After: K` | the connection is aborted after K fragments: no finish, no `[DONE]`. Needs `X-Mock-Tool-Calls`; past the last fragment it does nothing |

`X-Mock-TTFT` and `X-Mock-TPOT` work as usual; TPOT is the pause between fragments. The calls are fixed
(`gateway.MockToolCall`, `gateway.MockToolFragments`), so a test knows what a client must end up with. Their arguments hold
Cyrillic, quotes and `<`, which are escaped twice on the way.

### TTFT without text

The load balancer's TTFT is the first byte of the body, which is the role chunk. The gateway's `tensorgate_ttft_seconds`
is observed on the first *text* token, and a tool calling stream has none. For such a stream it is observed on the first
tool call fragment, the first thing besides the role that a client can act on. TPOT is then the gap between fragments.

## Over gRPC

```
tensorgate -grpc-addr :9000          # the gateway: HTTP on :8080 as before, gRPC on :9000
mockupstream --grpc-addr :9101       # the mock backend, the same service
```

Both serve `tensorgate.v1.Completions/StreamChat` with the same mock as the HTTP endpoint
([internal/gateway/grpc.go](internal/gateway/grpc.go)), and the same validation and metrics: one `tensorgate_requests_total`
counts requests of both protocols. There is no command line client in the repo; [grpc_test.go](internal/gateway/grpc_test.go)
is the example of a client.

- **Mock settings** are call metadata, the same names in lowercase: `x-mock-ttft`, `x-mock-tpot`, `x-mock-tokens`,
  `x-mock-tool-calls`, `x-mock-cut-after`. A wrong value is `INVALID_ARGUMENT`, like a 400 over HTTP.
- **Same stream.** `TestGRPCAndHTTPStreamsAgree` reads a stream over gRPC and over HTTP, converts the events back to chunks,
  and they are equal but for the id and the time. This holds for text and for parallel tool calls.
- **Not the same timing.** gRPC sends a token every TPOT and does no coalescing; there is no burst after a late wakeup.
  HTTP does both ([internal/sse/coalesce.go](internal/sse/coalesce.go)). HTTP/2 does its own framing.

### Cancel and deadline

Both end the context of the stream on the server, and the handler returns at once, also from the middle of a pause between
tokens, not at its next send (`TestGRPCClientCancelStopsTheHandler` sleeps 5s between tokens and the handler
is gone in far less). A client sets the deadline on its context (`context.WithTimeout`) and gRPC sends it along with the call.

- The client sees the difference: `CANCELED` against `DEADLINE_EXCEEDED`.
- **The server doesn't, so the metrics don't either:** both are `canceled`. When a deadline passes, the client resets the stream itself,
  and the reset can arrive before the server's own deadline timer fires, so the server's context ends with `Canceled`.
  A `deadline_exceeded` outcome would be wrong some of the time. If the deadlines have to be counted, count them on the client.

### A cut stream

`X-Mock-Cut-After` over gRPC ends the call with the status `UNAVAILABLE` after K fragments. In gRPC `io.EOF` from `Recv` is the
only clean end, so a client that reads until `io.EOF` can't mistake a cut stream for a finished one: the same
rule as "no `[DONE]` means broken" over SSE, but the protocol enforces it. The outcome is `aborted`.

`UNAVAILABLE` is what the mock returns. A real cut can end with another code (`INTERNAL` after an HTTP/2 reset, for one),
so a client treats any error from `Recv` as a broken stream, not only `UNAVAILABLE`. And `UNAVAILABLE` is the code retry
wrappers usually retry: gRPC's own retry never repeats a call after its first message, a hand-written wrapper may.

### Shutdown

On SIGTERM the gRPC server stops at once and cuts the open streams, like the HTTP server does with its SSE streams: a stream
can run for minutes and waiting for each to finish would hold the shutdown. A client sees `UNAVAILABLE`.

## Size

`go test -v -run TestProtoIsSmallerThanSSEJSON ./internal/gateway/` sends real mock streams through the converter and
counts the bytes. The JSON side is the whole SSE body (`data: ` and the blank lines included); the protobuf side is each
message plus the 5 byte gRPC prefix. HTTP/2 and chunked framing are on neither side.

| stream | SSE + JSON | JSON, gzip flushed per event | protobuf |
|---|---|---|---|
| text, 20 tokens | 4647 B | 523 B | 448 B (9.6% of JSON) |
| text, 200 tokens | 42908 B | 2693 B | 3789 B (8.8% of JSON) |
| 3 parallel tool calls | 13842 B | 1113 B | 1017 B (7.3% of JSON) |

A token is about 14 bytes of protobuf (the text plus 4 of tags and lengths) against about 210 bytes of JSON.

Read the gzip column with care. The mock's text is `" token_N"`, which compresses far better than a real answer would, and on 200 tokens
gzipped JSON even beats protobuf. So the honest claim is: protobuf is about a tenth of uncompressed SSE JSON; against gzip it
is a smaller gain than that, and the mock can't say how much. Compression of a live stream also has to flush after every event, or tokens wait for the
encoder. Real text hasn't been measured.

## Keeping the two in sync

The chunk structs and the `.proto` are two hand-written descriptions of one stream, and nothing links them, so three checks do:

1. **Round trip** (`TestProtoRoundTripOfRealStreams`): real streams from the mock, text and tool calls, go chunks -> events -> bytes -> events -> chunks
   and must come out equal.
2. **Field coverage** (`TestProtoConverterCoversEveryField`): every field of the chunk structs and of the `.proto` messages is
   either handled or excluded with a reason. A new field on either side fails the test until someone decides what it means on the other.
3. **Fresh generated code** (`make proto-check`): the committed `*.pb.go` must be what the `.proto` generates. Needs `protoc`; building and
   testing don't (the generated code is committed, and `make proto` regenerates it).

## Not covered

More than one choice (`n > 1`), multimodal content, `usage` in a stream, `content_filter` and other finish reasons, tool types other than
`function`. gRPC has no admission control (the rate limit and the stream limit are HTTP middlewares), only a limit of
streams per connection (`-grpc-max-streams`, 100), and the load balancer does not speak gRPC: `-grpc-addr` can't be combined with `-upstreams`.
