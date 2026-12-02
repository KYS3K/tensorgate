# ringsim

8 replicas, 32 decode slots each, prefill 12000 tokens/s, KV cache for prefixes 150k tokens, 2000 prefixes (Zipf), 32 req/s,
600s of traffic, the first 120s are not counted, 5 seeds. A table cell is the mean over the seeds, (lo–hi) the smallest and the biggest.
The simulation has no wall clock and no hardware in it: the same command gives the same numbers anywhere (go1.27.4-X:nodwarf5).
A p99 of many seconds means the replica is overloaded: its queue grows during the whole run, and the number depends on the length of the run.

## 1. Spread of keys and what moves when the set of replicas changes

The biggest node's share divided by the average, 8 nodes. `keys` are 200k random keys, `traffic` are the 2000 prefixes weighted by popularity.
The most popular prefix alone is 17% of the traffic, so any scheme that keeps a prefix on one node has `traffic` of at least 1.35.
Every cell is the mean over 30 layouts (other node names, another hash of the prefixes), (lo–hi) the smallest and the biggest.

| scheme | points per node | max/avg keys | max/avg traffic |
| --- | --- | --- | --- |
| hash mod N | - | 1.01 (1.00–1.01) | 2.19 (1.82–2.92) |
| ring | 1 | 2.70 (1.38–4.80) | 3.05 (1.83–5.58) |
| ring | 5 | 1.71 (1.27–2.36) | 2.54 (1.90–3.23) |
| ring | 10 | 1.49 (1.13–1.91) | 2.22 (1.65–3.17) |
| ring | 50 | 1.21 (1.11–1.40) | 2.27 (1.88–3.00) |
| ring | 150 | 1.12 (1.04–1.21) | 2.18 (1.71–3.06) |
| ring | 500 | 1.06 (1.03–1.12) | 2.14 (1.72–2.87) |

Share of keys that change their node when one node joins (8 to 9) or leaves (8 to 7), mean over the layouts:

| change | keys moved | traffic moved | the least possible (keys) |
| --- | --- | --- | --- |
| hash mod N, node joins | 88.9% (88.8%–89.0%) | 89.6% (75.8%–96.0%) | 11.1% |
| ring, node joins | 11.1% (9.0%–13.7%) | 12.4% (5.0%–31.2%) | 11.1% |
| hash mod N, node leaves | 87.5% (87.3%–87.7%) | 86.2% (65.2%–95.1%) | 12.5% |
| ring, node leaves | 12.8% (10.5%–14.8%) | 13.0% (4.9%–32.8%) | 12.5% |

## 2. Steady state

TTFT is the time from the arrival to the end of the prefill, in ms. Imbalance is the busiest replica's outstanding requests / the average, measured every second.

### Zipf s = 0.8

| policy | cache hits | TTFT p50 | TTFT p99 | imbalance | worst moment | requests max/avg |
| --- | --- | --- | --- | --- | --- | --- |
| round-robin | 26.1% | 127 | 612 (568–709) | 1.26 | 1.64 | 1.00 |
| least-outstanding | 26.1% | 167 | 853 (790–940) | 1.05 | 1.16 | 1.02 |
| hash mod N | 66.1% | 42 | 702 (571–941) | 1.62 | 2.47 | 1.51 |
| ring | 66.2% | 41 | 671 (594–824) | 1.56 | 2.37 | 1.42 |
| ring + bounded loads (0.25) | 59.6% | 69 | 637 (604–673) | 1.26 | 1.41 | 1.15 |
| random | 26.3% | 176 | 994 (900–1087) | 1.38 | 1.88 | 1.03 |

### Zipf s = 1.1

| policy | cache hits | TTFT p50 | TTFT p99 | imbalance | worst moment | requests max/avg |
| --- | --- | --- | --- | --- | --- | --- |
| round-robin | 59.2% | 34 | 458 (428–510) | 1.26 | 1.66 | 1.00 |
| least-outstanding | 59.1% | 67 | 573 (557–600) | 1.05 | 1.16 | 1.03 |
| hash mod N | 86.5% | 52 | 85111 (16981–145984) | 6.25 | 6.96 | 2.39 |
| ring | 86.6% | 42 | 69347 (1847–252212) | 5.01 | 5.85 | 2.31 |
| ring + bounded loads (0.25) | 81.3% | 17 | 423 (412–441) | 1.28 | 1.41 | 1.24 |
| random | 59.1% | 71 | 593 (564–622) | 1.38 | 1.87 | 1.03 |

## 3. How tight the bound is (Zipf s = 1.1)

slack is the epsilon of bounded loads: a replica takes requests while it carries less than (1+slack) times the average.

| slack | cache hits | TTFT p50 | TTFT p99 | imbalance | worst moment |
| --- | --- | --- | --- | --- | --- |
| 0.05 | 74.1% | 22 | 490 (466–507) | 1.10 | 1.23 |
| 0.10 | 76.8% | 20 | 471 (436–498) | 1.15 | 1.28 |
| 0.25 | 81.3% | 17 | 423 (412–441) | 1.28 | 1.41 |
| 0.50 | 83.9% | 16 | 405 (389–423) | 1.50 | 1.66 |
| 1.00 | 85.6% | 16 | 496 (394–572) | 1.87 | 2.13 |
| 2.00 | 86.0% | 26 | 3219 (1605–4049) | 2.53 | 3.11 |
| no bound | 86.6% | 42 | 69347 (1847–252212) | 5.01 | 5.85 |
| least-outstanding, for comparison | 59.1% | 67 | 573 (557–600) | 1.05 | 1.16 |

## 4. A replica joins or leaves at t = 360 s (Zipf s = 1.1)

### A 9th replica joins with a cold cache

Cache hits by 30-second window, the column is seconds from the change:

| policy | -90 | -60 | -30 | +0 | +30 | +60 | +90 | +120 | +150 | +180 | +210 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| round-robin | 58.6% | 58.9% | 58.7% | 56.1% | 59.8% | 59.6% | 58.8% | 59.3% | 59.8% | 60.5% | 59.7% |
| least-outstanding | 58.6% | 57.7% | 59.1% | 56.8% | 59.8% | 59.8% | 59.4% | 58.6% | 59.4% | 59.5% | 58.7% |
| hash mod N | 87.0% | 85.9% | 86.5% | 69.0% | 80.6% | 85.2% | 86.8% | 87.3% | 88.0% | 88.0% | 88.9% |
| ring | 87.1% | 86.2% | 86.6% | 84.1% | 85.7% | 87.5% | 87.6% | 87.7% | 88.0% | 88.0% | 88.8% |
| ring + bounded loads (0.25) | 81.9% | 80.9% | 81.0% | 78.9% | 81.2% | 82.6% | 82.0% | 81.1% | 82.3% | 82.7% | 82.8% |
| random | 59.6% | 58.3% | 59.3% | 56.0% | 59.2% | 59.5% | 59.5% | 58.4% | 59.4% | 59.7% | 59.3% |

TTFT p99 in ms, all seeds together:

| policy | 120 s before | first 60 s after | 60–180 s after |
| --- | --- | --- | --- |
| round-robin | 461 | 465 | 436 |
| least-outstanding | 577 | 596 | 548 |
| hash mod N | 89352 | 86087 | 46225 |
| ring | 139115 | 174909 | 225804 |
| ring + bounded loads (0.25) | 418 | 449 | 402 |
| random | 580 | 587 | 557 |

### Replica r3 leaves

Cache hits by 30-second window, the column is seconds from the change:

| policy | -90 | -60 | -30 | +0 | +30 | +60 | +90 | +120 | +150 | +180 | +210 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| round-robin | 58.6% | 58.9% | 58.7% | 58.2% | 59.7% | 60.0% | 58.9% | 58.4% | 59.2% | 59.8% | 59.3% |
| least-outstanding | 58.6% | 57.7% | 59.1% | 59.0% | 59.3% | 60.1% | 59.1% | 58.2% | 59.4% | 60.3% | 59.4% |
| hash mod N | 87.0% | 85.9% | 86.5% | 69.0% | 80.7% | 84.5% | 84.5% | 84.0% | 85.0% | 85.0% | 85.6% |
| ring | 87.1% | 86.2% | 86.6% | 83.6% | 84.2% | 85.1% | 84.4% | 84.1% | 84.9% | 85.2% | 85.8% |
| ring + bounded loads (0.25) | 81.9% | 80.9% | 81.0% | 79.0% | 79.7% | 80.7% | 79.8% | 79.1% | 80.4% | 80.8% | 81.1% |
| random | 59.6% | 58.3% | 59.3% | 58.2% | 59.2% | 59.4% | 59.7% | 58.9% | 59.3% | 60.4% | 59.5% |

TTFT p99 in ms, all seeds together:

| policy | 120 s before | first 60 s after | 60–180 s after |
| --- | --- | --- | --- |
| round-robin | 461 | 480 | 492 |
| least-outstanding | 577 | 591 | 593 |
| hash mod N | 89352 | 91675 | 77206 |
| ring | 139115 | 176795 | 232725 |
| ring + bounded loads (0.25) | 418 | 448 | 464 |
| random | 580 | 688 | 621 |

## 5. Do the conclusions hold when the assumptions change?

Cache hits and TTFT p99 (ms) of least-outstanding, the plain ring and the ring with bounded loads (0.25), one assumption changed at a time.

| assumption | LOR hits | LOR p99 | ring hits | ring p99 | bounded ring hits | bounded ring p99 |
| --- | --- | --- | --- | --- | --- | --- |
| as in the other tables | 59.1% | 573 | 86.6% | 69347 | 81.3% | 423 |
| cache 2x smaller (75k tokens) | 49.2% | 628 | 77.6% | 70787 | 72.3% | 501 |
| cache 4x bigger (600k tokens) | 76.8% | 460 | 94.5% | 68352 | 92.1% | 320 |
| prefill 2x faster | 59.2% | 239 | 86.6% | 66734 | 81.2% | 189 |
| prefill 2x slower, load 0.6x | 58.9% | 1220 | 86.6% | 1055 | 80.2% | 923 |
| load 1.4x | 59.1% | 688 | 86.3% | 305699 | 81.7% | 469 |
| 500 prefixes instead of 2000 | 71.1% | 481 | 99.4% | 111828 | 96.5% | 229 |
| 10000 prefixes | 50.6% | 649 | 73.7% | 48199 | 69.7% | 529 |
| 16 replicas, load 2x | 59.3% | 578 | 94.8% | 397438 | 88.1% | 371 |

