# Prefix-aware routing

Why, how it works in the gateway, and what the simulation says about it. The numbers come from
[bench/2026-11-28-ringsim/results.md](bench/2026-11-28-ringsim/results.md), a model and not a measurement, see [Limits](#limits).

## Why

An inference replica keeps the KV cache of the prompts it has seen. A request whose prompt starts like an earlier one
(the same system prompt, the same few-shot examples, the same conversation so far) can skip the prefill of that start,
which is most of its TTFT and most of the GPU time it costs. That works only on the replica that holds the cache.
Least-outstanding sends such requests to every replica in turn, so each replica prefills the same start again.

## How it works

`-lb-balancing prefix` (the default is `lor`, nothing changes without the flag).

1. **Key** ([internal/lb/prefix.go](internal/lb/prefix.go)). The prompt is the messages written as `role\ncontent\n`, cut
   into blocks of `-lb-prefix-block-bytes` (256). The hash of each block includes the hash of the block before it,
   and the model name is the seed. The key is the hash of the first `-lb-prefix-blocks` (2) full blocks. Only full
   blocks count, like in an inference server's prefix cache. A prompt shorter than one block has no key and goes to
   least-outstanding.
2. **Ring** ([internal/hashring](internal/hashring)). Every upstream has `-lb-ring-vnodes` (150) points on a circle of 2^64
   positions, at the hash of `name#i`. A key belongs to the upstream of the first point at or after it. When an upstream joins or
   leaves, only the keys of its points move (about 1/N of them), unlike `hash(key) % N`, which moves almost all.
3. **Bounded loads** ([internal/lb/pool.go](internal/lb/pool.go), `pickFor`). One hot prefix would sit on one upstream
   forever. An upstream takes a request while its in-flight count plus one is at most `ceil((1+slack) * (total+1) / alive)`
   (`-lb-prefix-slack`, 0.25). Past that, the walk goes on clockwise to the next upstream that is alive, not tried yet and
   below the cap. If nobody is, least-outstanding decides.
4. A dead upstream stays on the ring. Its keys go to the next ones while it is down and come back when it is back.
   Retries walk the same ring, so a retry lands where the key would go if the first upstream were gone.

`tensorgate_lb_prefix_route_total{result}`: `home` (the upstream the key belongs to), `spill` (the next one took it),
`no_key`, `fallback`. The share of `home` is the nearest thing to a hit rate that the gateway can see.

## Simulation

[cmd/ringsim](cmd/ringsim): a discrete-event model. A replica has a prefill queue that serves one request at a time at
12000 tokens/s, 32 decode slots, and an LRU cache of whole prefixes (150k tokens, about 80 of them). A request that
finds its prefix cached prefills only its own tail. 2000 prefixes by Zipf popularity, 32 requests/s, 8 replicas. Every
policy replays the same traffic, 5 seeds, and every seed also gets another hash of the prefixes and other node names,
because one layout of the hot prefixes is one draw of luck. `go run ./cmd/ringsim` takes seconds and prints the same
numbers anywhere.

### Where keys land and what moves (30 layouts)

| scheme | max/avg keys | max/avg traffic | keys moved when a node joins | when one leaves |
| --- | --- | --- | --- | --- |
| hash mod N | 1.01 | 2.19 (1.82–2.92) | 88.9% | 87.5% |
| ring, 150 points | 1.12 (1.04–1.21) | 2.18 (1.71–3.06) | 11.1% (least possible 11.1%) | 12.8% (12.5%) |

The spread of keys by points per node: 1 → 2.70, 5 → 1.71, 10 → 1.49, 50 → 1.21, 150 → 1.12, 500 → 1.06.
`traffic` is the same with every prefix weighted by its popularity: the most popular prefix is 17% of the requests,
so no scheme that keeps a prefix on one node can go below 1.35.

### Steady state

| Zipf s | policy | cache hits | TTFT p50, ms | TTFT p99, ms | busiest / average |
| --- | --- | --- | --- | --- | --- |
| 0.8 | least-outstanding | 26.1% | 167 | 853 | 1.05 |
| 0.8 | ring | 66.2% | 41 | 671 | 1.56 |
| 0.8 | ring + bounded loads | 59.6% | 69 | 637 | 1.26 |
| 1.1 | least-outstanding | 59.1% | 67 | 573 | 1.05 |
| 1.1 | hash mod N | 86.5% | 52 | overloaded | 6.25 |
| 1.1 | ring | 86.6% | 42 | overloaded | 5.01 |
| 1.1 | ring + bounded loads | 81.3% | 17 | 423 | 1.28 |

### The bound (Zipf 1.1)

| slack | cache hits | TTFT p99, ms | busiest / average |
| --- | --- | --- | --- |
| 0.05 | 74.1% | 490 | 1.10 |
| 0.25 | 81.3% | 423 | 1.28 |
| 0.5 | 83.9% | 405 | 1.50 |
| 1 | 85.6% | 496 | 1.87 |
| 2 | 86.0% | 3219 | 2.53 |
| no bound | 86.6% | overloaded | 5.01 |

### A replica joins or leaves

Cache hits in the first 30 seconds after the change, against 86.5% before: hash mod N 69.0%, ring 84.1% (join) and
83.6% (leave). With bounded loads 78.9% and 79.0% against 81.0%. The ring is back to its level within a minute.
Round-robin and least-outstanding do not care: their hit rate is the same before and after.

## What to take from it

- Affinity pays: 59% to 81% hits at Zipf 1.1 and 26% to 60% at 0.8, and the median TTFT of the ring with bounded loads is
  2 to 4 times lower than least-outstanding's (17 against 67 ms, 69 against 167 ms). The p99 is 25% lower
  than least-outstanding's (423 against 573 ms, 637 against 853 ms) but not better than round-robin's at 0.8 (612 ms): it is set by
  the queue and by the requests that miss, not by the ones that hit.
- **The plain ring is dangerous when one prefix is hot.** The replica that owns it carries 2.3 times the average and
  saturates. `hash mod N` is no better in steady state, its only fault is that it moves almost everything on a change.
- **Bounded loads removes the danger and costs about 5 points of hit rate** at 0.25. 0.25 to 0.5 was the best here.
- A rule for the slack: `1 + slack` must stay below `1 / utilization`, otherwise the cap lets a replica go past what it
  can serve. Here the decode slots are 47% busy, a replica saturates at about 2.1 times the average, and slack 1
  is the edge while 2 is over it. Pick the slack from the real utilization, not from the value that is common.
- Side finding: least-outstanding is a poor fit for TTFT. Its p99 sits between choosing at random and round-robin
  (Zipf 0.8: 994 ms random, 853 least-outstanding, 612 round-robin; Zipf 1.1: 593, 573, 458). It balances
  the requests in flight, while TTFT is made by the prefill queue, and round-robin sends each replica more regular arrivals than
  chance does. The numbers are measured, the explanation is a guess that fits them.

## Limits

This is a model. It does not say what a real GPU does.

- The gain of a hit is assumed: a hit skips the prefill of the whole prefix, at a fixed rate. Real servers share
  compute between prefill and decode, cache blocks and not whole prefixes, and keep running sequences in the same memory.
- One model and one kind of traffic. The popularity of prefixes (Zipf 0.8 and 1.1) is a guess. Real traffic has
  sessions, and a conversation's prefix grows with every turn.
- The sensitivity table in the results (cache size, prefill speed, load, number of prefixes, 16 replicas) moves the numbers and not the order:
  bounded loads beats least-outstanding in cache hits in every row, and in p99 as well. The plain ring is overloaded in all rows but one.
- The gateway cuts blocks by bytes of the prompt text, it has no tokenizer, so its blocks do not line up with the ones
  of the inference server. The key only has to be the same for the same start, and it is.
- One gateway. Several gateways agree on the key because the hash is deterministic, but each counts load from
  its own requests only.

## Open

- A new replica starts cold and gets 1/N of the keys at once, see the join table: a slow start would spread that over a minute.
- Parsing the body costs 2.4 µs for 1 KiB, 42 µs and 115 KB of garbage for 32 KiB, 0.65 ms and 1.6 MB for 512 KiB. The key needs only
  the first 512 bytes of text, a streaming parser could stop there.
- A measurement on a real inference server (vLLM with prefix caching) is the only thing that can confirm the size of the effect.
