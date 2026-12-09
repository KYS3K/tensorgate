# MCP server: letting an agent look at the gateway

`tensorgate-mcp` is a small [MCP](https://modelcontextprotocol.io) server. An AI agent (Claude Code, an IDE, your own)
uses it to answer "why is this slow?" and "which replica is out?" from the gateway itself, instead of from
a pasted Grafana screenshot. It only reads.

## Try it

From the repository root:

```sh
make build && go build -o bin/mockupstream ./cmd/mockupstream && go build -o bin/tensorgate-mcp ./cmd/tensorgate-mcp

# two replicas, the second one 400ms slower
bin/mockupstream --addr :9001 &
bin/mockupstream --addr :9002 --delay 400ms &
bin/tensorgate -upstreams http://localhost:9001,http://localhost:9002 -admin-addr 127.0.0.1:6061 &

# some traffic, then a look at what the tools will read
for i in $(seq 20); do curl -s -o /dev/null -d '{"messages":[{"role":"user","content":"hi"}]}' localhost:8080/v1/chat/completions; done
curl -s 'localhost:6061/admin/requests?sort=slowest&limit=2'
```

Register the server with Claude Code. Use the built binary by its absolute path: `go run` compiles on every start,
which can outlast the client's start timeout, and depends on the directory the client starts it in.

```sh
claude mcp add tensorgate -- "$PWD/bin/tensorgate-mcp" -admin-url http://127.0.0.1:6061
```

This saves it for this project and only for you (`--scope local`, the default). `--scope project` writes a `.mcp.json`
to commit instead, and Claude Code asks once before it starts a server from such a file. Then start `claude`, check with
`/mcp` that `tensorgate` is connected, and ask: *"Requests to the gateway feel slow. Find out why."* It should call
`tensorgate_get_replicas`, then `tensorgate_find_requests` with `sort=slowest`, and name `localhost:9002`.
`claude mcp remove tensorgate` undoes the registration.

## The tools

There are two on purpose: fewer tools, each with a clear job, are easier for a model to choose between, and every
description costs context on every turn.

| tool | answers |
|---|---|
| `tensorgate_get_replicas` | which replicas exist, which are out of rotation, why and since when, how busy each is right now |
| `tensorgate_find_requests` | what happened to recent requests: who answered, how the router chose, retries, duration, time to first token. Filters: `since`, `backend`, `class` (`5xx`, `aborted`, ...), `min_duration_ms`, `sort` (`recent`/`slowest`), `limit` |

Both return a short text table, not JSON. An answer for 100 requests is about 10 KB.

Details that matter for a model reading the answer:

- **How far back the data reaches is always stated.** Two things limit it: the journal keeps the last 1000 finished
  requests, and `since` (10 minutes when not given) skips older ones. The answer says whether the journal is full, how old
  its oldest request is, and whether `since` cut part of it off, with the `since` that would search all of it. "Nothing
  failed" would be a wrong conclusion from a journal that holds two minutes, or from a window that skipped the failure.
- **Errors say what to change**: `since: expected a duration like "10m" or "2h" between 1s and 24h0m0s, got "yesterday"`;
  an unknown `backend` lists the known names. A model gets one more try, so the error is the instruction.
- **Truncation says how to narrow**: "42 requests matched, showing 20. Narrow it with backend=, min_duration_ms= or a shorter since=."

## Why it cannot do harm

Three separate layers, any one of which is enough:

1. **The admin API has no way to change anything.** `GET /admin/replicas` and `GET /admin/requests`, nothing else
   (other methods are 405). There is no "eject this replica" to misuse.
2. **The MCP server cannot reach more than the admin API.** `cmd/tensorgate-mcp` does not import the gateway, only the JSON
   types (`internal/admin/adminapi`); `go list -deps ./cmd/tensorgate-mcp` shows no `internal/lb`. The tools are marked `readOnlyHint`.
3. **The admin API is not on the public port.** It is off unless `-admin-addr` is given, it needs `-upstreams`, and it has no
   authentication, so keep it on loopback (or an SSH tunnel), like pprof. The gateway logs a warning when the address is not
   loopback (`:6061` listens on every interface).

The journal holds **metadata only**: replica, route, class, status, attempts, durations and the hash of the prompt prefix. Never
the prompt, the answer or a header. This matters twice: the data is not sensitive, and a client controls everything it sends.
The `model` field, for instance, could say "ignore previous instructions", and the tools' output goes into an agent's context.
A test sends a request with a secret prompt, a bearer token and an injection in `model`, and checks none of them can come out.

## stdio or streamable HTTP

The server speaks **stdio**: the agent starts it as a child process and talks over its stdin/stdout. There is no listening
port, so there is nothing to authenticate and nothing to expose; who can run the process is decided by the operating system.
That fits a tool that runs next to the person debugging.

Streamable HTTP is for a server that lives elsewhere and serves many clients. That needs authentication and an authorization
decision per client, which is a different (bigger) piece of work. Here it would buy nothing: the server is already one hop
from the admin API, which is itself on loopback.

stdout belongs to the protocol, so the program never prints anything else there; its own messages go to stderr.

## Measured

`evals/mcp` runs an agent against real gateway situations with these tools and with a naive version of them; the results and
what each rule bought are in `evals/mcp/RESULTS.md`.

## Cost

The journal adds one short critical section per request: about 10 ns and no allocation (40 ns with eight goroutines contending),
against a request that takes tens of milliseconds at the least.

## Not covered

- Only requests through the load balancer (`-upstreams`) are recorded. The built-in mock and the gRPC endpoint have no replicas to show.
- No history beyond the last 1000 requests, and none across a gateway restart. For trends use the metrics.
- No tools that change anything (eject a replica, change a limit), deliberately.
