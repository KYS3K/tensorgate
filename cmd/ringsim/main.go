// Command ringsim compares ways of choosing a replica for a chat request: round-robin, least-outstanding,
// hash mod N, a consistent hash ring and the ring with bounded loads. The replicas have a KV cache of prompt
// prefixes, a request that finds its prefix there skips most of the prefill. It is a model, not a measurement:
// every number comes from the assumptions in defaultParams.
//
//	go run ./cmd/ringsim                  # all experiments, a few seconds
//	go run ./cmd/ringsim -exp eps -seeds 10
package main

import (
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"strings"
)

func main() {
	exp := flag.String("exp", "all", "static, steady, eps, change, sens or all")
	seeds := flag.Int("seeds", 5, "traces per configuration; a policy meets the same traces as the others")
	flag.Parse()

	p := defaultParams()
	fmt.Printf("# ringsim\n\n")
	fmt.Printf("%d replicas, %d decode slots each, prefill %.0f tokens/s, KV cache for prefixes %dk tokens, %d prefixes (Zipf), %.0f req/s,\n",
		p.replicas, p.slots, p.prefillRate, p.cacheTokens/1000, p.prefixes, p.arrivalRate)
	fmt.Printf("%.0fs of traffic, the first %.0fs are not counted, %d seeds. A table cell is the mean over the seeds, (lo–hi) the smallest and the biggest.\n",
		p.duration, p.warmup, *seeds)
	fmt.Printf("The simulation has no wall clock and no hardware in it: the same command gives the same numbers anywhere (%s).\n", runtime.Version())
	fmt.Printf("A p99 of many seconds means the replica is overloaded: its queue grows during the whole run, and the number depends on the length of the run.\n\n")

	run := map[string]func(params, int){
		"static": expStatic, "steady": expSteady, "eps": expEps, "change": expChange, "sens": expSensitivity,
	}
	order := []string{"static", "steady", "eps", "change", "sens"}
	if *exp != "all" {
		if _, ok := run[*exp]; !ok {
			fmt.Fprintf(os.Stderr, "unknown -exp %q\n", *exp)
			os.Exit(2)
		}
		order = []string{*exp}
	}
	for _, name := range order {
		run[name](p, *seeds)
	}
}

func table(header []string, rows [][]string) {
	fmt.Println("| " + strings.Join(header, " | ") + " |")
	sep := make([]string, len(header))
	for i := range sep {
		sep[i] = "---"
	}
	fmt.Println("| " + strings.Join(sep, " | ") + " |")
	for _, r := range rows {
		fmt.Println("| " + strings.Join(r, " | ") + " |")
	}
	fmt.Println()
}

func ms(s float64) string  { return fmt.Sprintf("%.0f", s*1000) }
func pct(x float64) string { return fmt.Sprintf("%.1f%%", x*100) }
func rng(a agg, f func(float64) string) string {
	return fmt.Sprintf("%s (%s–%s)", f(a.mean), f(a.lo), f(a.hi))
}
func ratio(x float64) string { return fmt.Sprintf("%.2f", x) }

// expStatic: where the keys land, without traffic in time
func expStatic(p params, _ int) {
	pmf := genTrace(p, 1).pmf
	fmt.Println("## 1. Spread of keys and what moves when the set of replicas changes")
	fmt.Println()
	fmt.Printf("The biggest node's share divided by the average, 8 nodes. `keys` are %dk random keys, `traffic` are the %d prefixes weighted by popularity.\n", spreadKeys/1000, p.prefixes)
	fmt.Printf("The most popular prefix alone is %.0f%% of the traffic, so any scheme that keeps a prefix on one node has `traffic` of at least %.2f.\n", pmf[0]*100, pmf[0]*float64(p.replicas))
	fmt.Printf("Every cell is the mean over %d layouts (other node names, another hash of the prefixes), (lo–hi) the smallest and the biggest.\n\n", staticSalts)

	collect := func(f func(salt uint64) spread) (keys, traffic agg) {
		var k, t []float64
		for salt := uint64(1); salt <= staticSalts; salt++ {
			s := f(salt)
			k, t = append(k, s.keys), append(t, s.traffic)
		}
		return aggregate(k), aggregate(t)
	}
	r2 := func(a agg) string { return rng(a, ratio) }

	rows := [][]string{}
	k, t := collect(func(salt uint64) spread { return measureSpread(8, pmf, modOwner(8), salt) })
	rows = append(rows, []string{"hash mod N", "-", r2(k), r2(t)})
	for _, v := range []int{1, 5, 10, 50, 150, 500} {
		k, t := collect(func(salt uint64) spread {
			r, idx := buildRing(8, v, salt)
			return measureSpread(8, pmf, ringOwner(r, idx), salt)
		})
		rows = append(rows, []string{"ring", fmt.Sprint(v), r2(k), r2(t)})
	}
	table([]string{"scheme", "points per node", "max/avg keys", "max/avg traffic"}, rows)

	fmt.Println("Share of keys that change their node when one node joins (8 to 9) or leaves (8 to 7), mean over the layouts:")
	fmt.Println()
	rows = rows[:0]
	add := func(name string, ideal float64, mk func(salt uint64) (owner, owner)) {
		var keys, traffic []float64
		for salt := uint64(1); salt <= staticSalts; salt++ {
			b, a := mk(salt)
			mv := measureMovement(pmf, b, a, salt)
			keys, traffic = append(keys, mv.keys), append(traffic, mv.traffic)
		}
		rows = append(rows, []string{name, rng(aggregate(keys), pct), rng(aggregate(traffic), pct), pct(ideal)})
	}
	add("hash mod N, node joins", 1.0/9, func(uint64) (owner, owner) { return modOwner(8), modOwner(9) })
	add("ring, node joins", 1.0/9, func(s uint64) (owner, owner) { return ringJoin(8, 150, s) })
	add("hash mod N, node leaves", 1.0/8, func(uint64) (owner, owner) { return modLeave(8) })
	add("ring, node leaves", 1.0/8, func(s uint64) (owner, owner) { return ringLeave(8, 150, s) })
	table([]string{"change", "keys moved", "traffic moved", "the least possible (keys)"}, rows)
}

// expSteady: all policies, two kinds of traffic
func expSteady(p params, seeds int) {
	fmt.Println("## 2. Steady state")
	fmt.Println()
	fmt.Println("TTFT is the time from the arrival to the end of the prefill, in ms. Imbalance is the busiest replica's outstanding requests / the average, measured every second.")
	fmt.Println()
	for _, s := range []float64{0.8, 1.1} {
		q := p
		q.zipfS = s
		fmt.Printf("### Zipf s = %.1f\n\n", s)
		rows := [][]string{}
		for _, mk := range factories(q) {
			sum, _, _ := runSeeds(q, mk, nil, seeds)
			rows = append(rows, []string{mk(1).name(), pct(sum.hit.mean), ms(sum.p50.mean), rng(sum.p99, ms),
				ratio(sum.imbalance.mean), ratio(sum.hotMax.mean), ratio(sum.served.mean)})
		}
		table([]string{"policy", "cache hits", "TTFT p50", "TTFT p99", "imbalance", "worst moment", "requests max/avg"}, rows)
	}
}

// expEps: the price of the bound
func expEps(p params, seeds int) {
	fmt.Println("## 3. How tight the bound is (Zipf s = 1.1)")
	fmt.Println()
	fmt.Println("slack is the epsilon of bounded loads: a replica takes requests while it carries less than (1+slack) times the average.")
	fmt.Println()
	rows := [][]string{}
	add := func(label string, slack float64) {
		mk := func(s uint64) policy {
			return &ring{label: label, vnodes: 150, slack: slack, salt: s, rng: rand.New(rand.NewPCG(s, 4))}
		}
		sum, _, _ := runSeeds(p, mk, nil, seeds)
		rows = append(rows, []string{label, pct(sum.hit.mean), ms(sum.p50.mean), rng(sum.p99, ms), ratio(sum.imbalance.mean), ratio(sum.hotMax.mean)})
	}
	for _, e := range []float64{0.05, 0.1, 0.25, 0.5, 1, 2} {
		add(fmt.Sprintf("%.2f", e), e)
	}
	add("no bound", -1)
	lo := func(s uint64) policy { return &leastOutstanding{rng: rand.New(rand.NewPCG(s, 1))} }
	sum, _, _ := runSeeds(p, lo, nil, seeds)
	rows = append(rows, []string{"least-outstanding, for comparison", pct(sum.hit.mean), ms(sum.p50.mean), rng(sum.p99, ms), ratio(sum.imbalance.mean), ratio(sum.hotMax.mean)})
	table([]string{"slack", "cache hits", "TTFT p50", "TTFT p99", "imbalance", "worst moment"}, rows)
}

// expChange: a replica joins or leaves in the middle
func expChange(p params, seeds int) {
	fmt.Println("## 4. A replica joins or leaves at t = 360 s (Zipf s = 1.1)")
	fmt.Println()
	const at = 360.0
	for _, c := range []struct {
		title string
		chg   *change
	}{
		{"A 9th replica joins with a cold cache", &change{at: at, add: true}},
		{"Replica r3 leaves", &change{at: at, victim: 3}},
	} {
		fmt.Printf("### %s\n\n", c.title)
		const step, from, to = 30.0, -3, 8
		header := []string{"policy"}
		for w := from; w < to; w++ {
			header = append(header, fmt.Sprintf("%+d", int(float64(w)*step)))
		}
		rows := [][]string{}
		p99rows := [][]string{}
		for _, mk := range factories(p) {
			_, all, _ := runSeeds(p, mk, c.chg, seeds)
			row := []string{mk(1).name()}
			for _, h := range windowHits(all, at, step, from, to) {
				row = append(row, pct(h))
			}
			rows = append(rows, row)
			p99rows = append(p99rows, []string{mk(1).name(),
				ms(p99Between(all, at-120, at)), ms(p99Between(all, at, at+60)), ms(p99Between(all, at+60, at+180))})
		}
		fmt.Println("Cache hits by 30-second window, the column is seconds from the change:")
		fmt.Println()
		table(header, rows)
		fmt.Println("TTFT p99 in ms, all seeds together:")
		fmt.Println()
		table([]string{"policy", "120 s before", "first 60 s after", "60–180 s after"}, p99rows)
	}
}

// expSensitivity: the assumptions that could decide the answer
func expSensitivity(p params, seeds int) {
	fmt.Println("## 5. Do the conclusions hold when the assumptions change?")
	fmt.Println()
	fmt.Println("Cache hits and TTFT p99 (ms) of least-outstanding, the plain ring and the ring with bounded loads (0.25), one assumption changed at a time.")
	fmt.Println()
	type variant struct {
		name string
		mod  func(*params)
	}
	variants := []variant{
		{"as in the other tables", func(*params) {}},
		{"cache 2x smaller (75k tokens)", func(q *params) { q.cacheTokens = 75_000 }},
		{"cache 4x bigger (600k tokens)", func(q *params) { q.cacheTokens = 600_000 }},
		{"prefill 2x faster", func(q *params) { q.prefillRate *= 2 }},
		{"prefill 2x slower, load 0.6x", func(q *params) { q.prefillRate /= 2; q.arrivalRate *= 0.6 }},
		{"load 1.4x", func(q *params) { q.arrivalRate *= 1.4 }},
		{"500 prefixes instead of 2000", func(q *params) { q.prefixes = 500 }},
		{"10000 prefixes", func(q *params) { q.prefixes = 10000 }},
		{"16 replicas, load 2x", func(q *params) { q.replicas = 16; q.arrivalRate *= 2 }},
	}
	rows := [][]string{}
	for _, v := range variants {
		q := p
		v.mod(&q)
		fs := factories(q)
		lor, _, _ := runSeeds(q, fs[1], nil, seeds)
		plain, _, _ := runSeeds(q, fs[3], nil, seeds)
		bnd, _, _ := runSeeds(q, fs[4], nil, seeds)
		rows = append(rows, []string{v.name, pct(lor.hit.mean), ms(lor.p99.mean), pct(plain.hit.mean), ms(plain.p99.mean), pct(bnd.hit.mean), ms(bnd.p99.mean)})
	}
	table([]string{"assumption", "LOR hits", "LOR p99", "ring hits", "ring p99", "bounded ring hits", "bounded ring p99"}, rows)
}
