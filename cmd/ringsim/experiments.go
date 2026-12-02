package main

import (
	"math"
	"math/rand/v2"
	"slices"
	"sort"

	"github.com/KYS3K/tensorgate/internal/hashring"
)

type policyFactory func(seed uint64) policy

func factories(p params) []policyFactory {
	return []policyFactory{
		func(uint64) policy { return &roundRobin{} },
		func(s uint64) policy { return &leastOutstanding{rng: rand.New(rand.NewPCG(s, 1))} },
		func(s uint64) policy { return &hashMod{salt: s} },
		func(s uint64) policy {
			return &ring{label: "ring", vnodes: 150, slack: -1, salt: s, rng: rand.New(rand.NewPCG(s, 2))}
		},
		func(s uint64) policy {
			return &ring{label: "ring + bounded loads (0.25)", vnodes: 150, slack: 0.25, salt: s, rng: rand.New(rand.NewPCG(s, 3))}
		},
		// last, the experiments address the others by position
		func(s uint64) policy { return &uniformRandom{rng: rand.New(rand.NewPCG(s, 9))} },
	}
}

// summary is what one run boils down to
type summary struct {
	hit       float64
	p50, p99  float64 // TTFT, seconds
	imbalance float64 // mean over time of the busiest replica's outstanding / the average
	hotMax    float64
	served    float64 // requests of the busiest replica / the average
}

func summarize(res *results, from, to float64) summary {
	var ttft []float64
	hits, n := 0, 0
	for _, s := range res.samples {
		if s.t < from || s.t >= to {
			continue
		}
		ttft = append(ttft, s.ttft)
		n++
		if s.hit {
			hits++
		}
	}
	sort.Float64s(ttft)
	out := summary{p50: percentile(ttft, 0.5), p99: percentile(ttft, 0.99), imbalance: res.imbalance, hotMax: res.hotMax}
	if n > 0 {
		out.hit = float64(hits) / float64(n)
	}
	sum, top := 0, 0
	for _, v := range res.served {
		sum += v
		top = max(top, v)
	}
	if sum > 0 {
		out.served = float64(top) / (float64(sum) / float64(len(res.served)))
	}
	return out
}

// agg is the mean of a metric over seeds with the smallest and the biggest value
type agg struct{ mean, lo, hi float64 }

func aggregate(v []float64) agg {
	a := agg{lo: math.Inf(1), hi: math.Inf(-1)}
	for _, x := range v {
		a.mean += x
		a.lo = min(a.lo, x)
		a.hi = max(a.hi, x)
	}
	a.mean /= float64(len(v))
	return a
}

type aggSummary struct {
	hit, p50, p99, imbalance, hotMax, served agg
}

func runSeeds(p params, mk policyFactory, chg *change, seeds int) (aggSummary, []*results, []*trace) {
	var hit, p50, p99, imb, hot, served []float64
	var all []*results
	var trs []*trace
	for seed := range seeds {
		tr := genTrace(p, uint64(seed)+1)
		res := newSimulation(p, tr, mk(uint64(seed)+1), chg).run()
		s := summarize(res, p.warmup, p.duration)
		hit = append(hit, s.hit)
		p50 = append(p50, s.p50)
		p99 = append(p99, s.p99)
		imb = append(imb, s.imbalance)
		hot = append(hot, s.hotMax)
		served = append(served, s.served)
		all = append(all, res)
		trs = append(trs, tr)
	}
	return aggSummary{aggregate(hit), aggregate(p50), aggregate(p99), aggregate(imb), aggregate(hot), aggregate(served)}, all, trs
}

// The static experiments have no time in them: they only look at where keys land. A layout of the ring and of
// the hot prefixes is one draw of luck, so every number is taken over many salts.
const (
	spreadKeys  = 200_000
	staticSalts = 30
)

// owner maps a key to the index of the node that owns it
type owner func(key uint64) int

func buildRing(n, vnodes int, salt uint64) (*hashring.Ring, map[string]int) {
	r := hashring.New(vnodes)
	idx := map[string]int{}
	for i := range n {
		name := nodeName(salt, i)
		idx[name] = i
		r.Add(name)
	}
	return r, idx
}

func ringOwner(r *hashring.Ring, idx map[string]int) owner {
	return func(k uint64) int { o, _ := r.Get(k); return idx[o] }
}

func modOwner(n int) owner { return func(k uint64) int { return int(k % uint64(n)) } }

func ringJoin(n, vnodes int, salt uint64) (before, after owner) {
	r, idx := buildRing(n, vnodes, salt)
	r2, idx2 := buildRing(n, vnodes, salt)
	idx2[nodeName(salt, n)] = n
	r2.Add(nodeName(salt, n))
	return ringOwner(r, idx), ringOwner(r2, idx2)
}

func ringLeave(n, vnodes int, salt uint64) (before, after owner) {
	r, idx := buildRing(n, vnodes, salt)
	r2, idx2 := buildRing(n, vnodes, salt)
	r2.Remove(nodeName(salt, n/2))
	return ringOwner(r, idx), ringOwner(r2, idx2)
}

// modLeave is hash mod (N-1) over the nodes that are left: the i-th of them
func modLeave(n int) (before, after owner) {
	gone := n / 2
	return modOwner(n), func(k uint64) int {
		i := int(k % uint64(n-1))
		if i >= gone {
			i++
		}
		return i
	}
}

// spread is the biggest node's share divided by the average
type spread struct{ keys, traffic float64 }

func measureSpread(n int, pmf []float64, own owner, salt uint64) spread {
	rng := rand.New(rand.NewPCG(7, salt))
	count := make([]float64, n)
	for range spreadKeys {
		count[own(rng.Uint64())]++
	}
	traffic := make([]float64, n)
	for prefix, w := range pmf {
		traffic[own(prefixKey(prefix, salt))] += w
	}
	return spread{keys: maxOverMean(count), traffic: maxOverMean(traffic)}
}

func maxOverMean(v []float64) float64 {
	sum, top := 0.0, 0.0
	for _, x := range v {
		sum += x
		top = max(top, x)
	}
	return top / (sum / float64(len(v)))
}

// movement is the share of keys that change their node when one node joins or leaves
type movement struct{ keys, traffic float64 }

func measureMovement(pmf []float64, before, after owner, salt uint64) movement {
	rng := rand.New(rand.NewPCG(9, salt))
	moved := 0
	for range spreadKeys {
		k := rng.Uint64()
		if before(k) != after(k) {
			moved++
		}
	}
	w := 0.0
	for prefix, p := range pmf {
		k := prefixKey(prefix, salt)
		if before(k) != after(k) {
			w += p
		}
	}
	return movement{keys: float64(moved) / spreadKeys, traffic: w}
}

// windowHits is the share of cache hits per window of `step` seconds around the change at `at`
func windowHits(all []*results, at, step float64, from, to int) []float64 {
	hits := make([]float64, to-from)
	total := make([]float64, to-from)
	for _, res := range all {
		for _, s := range res.samples {
			w := int(math.Floor((s.t-at)/step)) - from
			if w < 0 || w >= len(hits) {
				continue
			}
			total[w]++
			if s.hit {
				hits[w]++
			}
		}
	}
	for i := range hits {
		if total[i] > 0 {
			hits[i] /= total[i]
		}
	}
	return hits
}

// p99Between is the TTFT p99 of requests that arrived in [from, to), over all the seeds
func p99Between(all []*results, from, to float64) float64 {
	var v []float64
	for _, res := range all {
		for _, s := range res.samples {
			if s.t >= from && s.t < to {
				v = append(v, s.ttft)
			}
		}
	}
	slices.Sort(v)
	return percentile(v, 0.99)
}
