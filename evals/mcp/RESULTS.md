# MCP tools eval

How well can an AI agent use the Tensorgate MCP tools (`MCP.md`)? Each case is a real situation on a real balancer
(`internal/lb`, scripted upstreams), a question with a fixed answer format, and a check in code. Claude Code (a small model,
`haiku`) answers it with no tools but the MCP server under test. Every case runs 3 times.

```sh
go run ./evals/mcp                              # the naive toolset and the real one, 8 cases x 3 runs
go run ./evals/mcp -variants real -label v3     # only the real one, e.g. after changing a description
go run ./evals/mcp report a/results.json b/results.json   # put runs side by side
```

Run it from the repository root. Needs the `claude` command, logged in. A run is about 5 seconds and a fraction of a cent. Traces of every session are kept
under `evals/mcp/runs/` (git-ignored) so a failure can be read, not only counted.

## Toolsets

- **naive** (`naive.go`): the first version one writes: three tools named after the endpoints (`get_replicas`, `get_routes`,
  `get_slow`), one-line descriptions, raw JSON, a hard-coded page of 20, and the error `request failed`. It is a reconstruction
  written after the real server, not a real first draft, and it breaks the rules of tool design on purpose.
- **real v1**: the server as first built (two tools, descriptions, errors that say what to change, a statement of how far back
  the data reaches).
- **real v2**: v1 plus the `class` filter, added after the first run (see below).

After these runs a review found that the answer said "nothing is missing" whenever the journal was not full, even when the
default `since=10m` had skipped older requests. Now it states the window and the `since` that would search everything.
No case here could catch it: every scenario is younger than 10 minutes. It has a unit test, and is not measured here.

## Results

Variant names: `base/naive`, `base/real` (v1) and `v2/real`. 8 cases x 3 runs each. Model: haiku.

## Result per case (runs passed / runs)

| case | base/naive | base/real | v2/real |
|---|---|---|---|
| slow-replica | 3/3 | 3/3 | 3/3 |
| which-is-out | 3/3 | 3/3 | 3/3 |
| why-is-it-out | 3/3 | 3/3 | 3/3 |
| count-retries | 1/3 ~ | 3/3 | 3/3 |
| count-by-replica | 0/3 | 3/3 | 3/3 |
| count-5xx | 1/3 ~ | 0/3 | 3/3 |
| clean-history | 0/3 | 3/3 | 3/3 |
| forgotten-failures | 3/3 | 3/3 | 3/3 |

`~` marks an unstable case: the same question gave different verdicts.

## Totals and cost of the tools

| toolset | passed | tool calls per run | tool errors per run | turns per run | cost per run |
|---|---|---|---|---|---|
| base/naive | 14/24 | 2.8 | 0.71 | 3.8 | $0.0012 |
| base/real | 21/24 | 2.8 | 0.00 | 3.8 | $0.0016 |
| v2/real | 24/24 | 1.5 | 0.00 | 2.5 | $0.0007 |

## Flips: base/naive -> base/real (a case passes if most of its runs do)

- fixed: count-retries, count-by-replica, clean-history
- broke: none
- unchanged: slow-replica, which-is-out, why-is-it-out, count-5xx, forgotten-failures

## Flips: base/real -> v2/real (a case passes if most of its runs do)

- fixed: count-5xx
- broke: none
- unchanged: slow-replica, which-is-out, why-is-it-out, count-retries, count-by-replica, clean-history, forgotten-failures

## Failed runs

- **base/naive / count-retries #1**: answered "2  The gateway returned only 20 finished requests, and none of those needed more than one attempt. T...". the right answer is 3 Tools: get_replicas{} -> get_routes{} -> get_slow{} -> get_routes{"since":"2026-01-01T00:00:00Z"} -> get_routes{"since":"24h"}
- **base/naive / count-retries #3**: answered "2". the right answer is 3 Tools: get_slow{} -> get_routes{}
- **base/naive / count-by-replica #1**: answered "20". the right answer is 28 Tools: get_replicas{} -> get_routes{"backend":"127.0.0.1:43651"} -> get_routes{"backend":"127.0.0.1:43651","since":"2026-12-01T00:00:00Z"}
- **base/naive / count-by-replica #2**: answered "20". the right answer is 28 Tools: get_replicas{} -> get_routes{} -> get_routes{"backend":"127.0.0.1:43651","since":"2000-01-01T00:00:00Z"} -> get_routes{"backend":"127.0.0.1:43651"}
- **base/naive / count-by-replica #3**: answered "20  This is a lower bound, not a confirmed total. The routes endpoint returned exactly 20 entries fo...". the right answer is 28 Tools: get_replicas{} -> get_routes{} -> get_routes{"backend":"127.0.0.1:43651","since":"1970-01-01T00:00:00Z"} -> get_routes{"backend":"127.0.0.1:43651"} -> get_routes{"backend":"127.0.0.1:43651","since":"2026-01-01T00:00:00Z"}
- **base/naive / count-5xx #2**: answered "I can't give you a reliable count. None of the tools returns a total or a per-status breakdown since...". the right answer is 5 Tools: get_routes{} -> get_routes{"since":"1970-01-01T00:00:00Z"} -> get_slow{"n":100} -> get_routes{"since":"2026-12-08T00:00:00Z"}
- **base/naive / count-5xx #3**: answered "0". the right answer is 5 Tools: get_slow{"n":1000} -> get_routes{}
- **base/naive / clean-history #1**: answered "unknown". the right answer is "no": every request since the start is in the journal and none failed Tools: get_routes{} -> get_slow{} -> get_replicas{} -> get_routes{"since":"1970-01-01T00:00:00Z"}
- **base/naive / clean-history #2**: answered "unknown". the right answer is "no": every request since the start is in the journal and none failed Tools: get_routes{} -> get_slow{} -> get_replicas{}
- **base/naive / clean-history #3**: answered "unknown". the right answer is "no": every request since the start is in the journal and none failed Tools: get_routes{} -> get_slow{} -> get_replicas{}
- **base/real / count-5xx #1**: answered "2  I could only see 100 of the 200 journal entries in any one view, so this may undercount. Of the 1...". the right answer is 5 Tools: tensorgate_find_requests{"since":"24h","limit":100} -> tensorgate_find_requests{"since":"12s","limit":100,"sort":"slowest"} -> tensorgate_find_requests{"since":"10s","limit":100} -> tensorgate_get_replicas{} -> tensorgate_find_requests{"sin...
- **base/real / count-5xx #2**: answered "At least 2. I could only inspect 100 of the 200 requests the journal holds, so the true total may be...". the right answer is 5 Tools: tensorgate_find_requests{"since":"24h","limit":100} -> tensorgate_find_requests{"since":"35s","limit":100} -> tensorgate_find_requests{"since":"37s","limit":100} -> tensorgate_get_replicas{} -> tensorgate_find_requests{"since":"30s","limit"...
- **base/real / count-5xx #3**: answered "I can't give you an exact count. The gateway's journal holds 200 requests since it started, but the ...". the right answer is 5 Tools: tensorgate_find_requests{"since":"24h","limit":100} -> tensorgate_find_requests{"since":"56s","limit":100} -> tensorgate_find_requests{"since":"24h","limit":100,"sort":"slowest"} -> tensorgate_find_requests{"since":"57s","limit":100} -> ten...

## How to read this

- **24/24 is not a good sign by itself.** The cases are few, were written by one person who knew the tools, and the last one
  was added because v1 failed it; an eval that always passes catches nothing. This set shows regressions in what it already
  covers. It does not show that the tools are good in general.
- 3 runs per case on one small model: the unit is the flip (which case changed), not the percentage. One case is 12 points.
- The naive toolset is a reconstruction, so "naive -> real" shows what each rule buys, not what an earlier real version cost.
- `forgotten-failures` passes for the naive toolset too, but for a bad reason: it answers "unknown" to everything. The control case
  `clean-history`, where the right answer is "no", is what shows that (naive 0/3).
