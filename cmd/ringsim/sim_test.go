package main

import (
	"math/rand/v2"
	"reflect"
	"testing"
)

func smallParams() params {
	p := defaultParams()
	p.duration = 120
	p.warmup = 20
	return p
}

func allPolicies() []policyFactory { return factories(smallParams()) }

func TestLRU(t *testing.T) {
	c := newLRU(100)
	if c.touch(1, 60) {
		t.Fatal("empty cache hit")
	}
	if !c.touch(1, 60) {
		t.Fatal("the prefix was not cached")
	}
	c.touch(2, 30)
	c.touch(1, 60) // 1 is the newest now
	c.touch(3, 50) // needs room: 2 is the oldest and goes first
	if c.touch(2, 30) {
		t.Fatal("the oldest prefix was not evicted")
	}
	if c.used > c.capacity {
		t.Fatalf("used %d over the capacity %d", c.used, c.capacity)
	}
	if c.touch(9, 500) || len(c.items) == 0 && c.used != 0 {
		t.Fatal("a prefix bigger than the whole cache must not be cached and must not wipe it")
	}
}

func TestTraceIsDeterministicAndSorted(t *testing.T) {
	p := smallParams()
	a, b := genTrace(p, 3), genTrace(p, 3)
	if !reflect.DeepEqual(a, b) {
		t.Fatal("the same seed gave different traces")
	}
	if reflect.DeepEqual(a.reqs, genTrace(p, 4).reqs) {
		t.Fatal("different seeds gave the same trace")
	}
	for i := 1; i < len(a.reqs); i++ {
		if a.reqs[i].t < a.reqs[i-1].t {
			t.Fatal("arrivals are not in time order")
		}
	}
}

func TestEveryRequestIsServedOnce(t *testing.T) {
	p := smallParams()
	tr := genTrace(p, 1)
	for _, mk := range allPolicies() {
		pol := mk(1)
		res := newSimulation(p, tr, pol, nil).run()
		total := 0
		for _, v := range res.served {
			total += v
		}
		if total != len(tr.reqs) {
			t.Errorf("%s: %d requests sent to replicas, the trace has %d", pol.name(), total, len(tr.reqs))
		}
		counted := 0
		for _, r := range tr.reqs {
			if r.t >= p.warmup {
				counted++
			}
		}
		if len(res.samples) != counted {
			t.Errorf("%s: %d requests finished their prefill, %d arrived after the warmup", pol.name(), len(res.samples), counted)
		}
	}
}

func TestSameSeedSameResult(t *testing.T) {
	p := smallParams()
	for _, mk := range allPolicies() {
		a := newSimulation(p, genTrace(p, 1), mk(1), nil).run()
		b := newSimulation(p, genTrace(p, 1), mk(1), nil).run()
		if !reflect.DeepEqual(a, b) {
			t.Errorf("%s is not deterministic", mk(1).name())
		}
	}
}

func TestRoundRobinSpreadsRequestsEvenly(t *testing.T) {
	p := smallParams()
	res := newSimulation(p, genTrace(p, 1), &roundRobin{}, nil).run()
	lo, hi := res.served[0], res.served[0]
	for _, v := range res.served {
		lo, hi = min(lo, v), max(hi, v)
	}
	if hi-lo > 1 {
		t.Errorf("round-robin gave %v", res.served)
	}
}

func TestOneReplicaAllPoliciesAgree(t *testing.T) {
	p := smallParams()
	p.replicas = 1
	tr := genTrace(p, 1)
	var want []sample
	for i, mk := range allPolicies() {
		res := newSimulation(p, tr, mk(1), nil).run()
		if i == 0 {
			want = res.samples
		} else if !reflect.DeepEqual(res.samples, want) {
			t.Errorf("%s differs from round-robin on a single replica", mk(1).name())
		}
	}
}

func TestUnboundedRingEqualsHugeSlack(t *testing.T) {
	p := smallParams()
	tr := genTrace(p, 1)
	unbounded := &ring{label: "a", vnodes: 150, slack: -1, rng: rand.New(rand.NewPCG(1, 1))}
	huge := &ring{label: "b", vnodes: 150, slack: 1e9, rng: rand.New(rand.NewPCG(1, 1))}
	a := newSimulation(p, tr, unbounded, nil).run()
	b := newSimulation(p, tr, huge, nil).run()
	if !reflect.DeepEqual(a.samples, b.samples) {
		t.Fatal("a slack of a billion changed what the ring does")
	}
}

func TestRingKeepsEachPrefixOnOneReplica(t *testing.T) {
	p := smallParams()
	res := newSimulation(p, genTrace(p, 1), &ring{label: "r", vnodes: 150, slack: -1, salt: 1}, nil).run()
	home := map[int]int{}
	for _, s := range res.samples {
		if h, ok := home[s.prefx]; ok && h != s.rep {
			t.Fatalf("prefix %d was served by replicas %d and %d", s.prefx, h, s.rep)
		}
		home[s.prefx] = s.rep
	}
}

func TestRemovedReplicaGetsNoNewRequests(t *testing.T) {
	p := smallParams()
	tr := genTrace(p, 1)
	chg := &change{at: 60, victim: 2}
	for _, mk := range allPolicies() {
		res := newSimulation(p, tr, mk(1), chg).run()
		for _, s := range res.samples {
			if s.rep == 2 && s.t >= 60 {
				t.Fatalf("%s sent a request that arrived at %.0fs to the removed replica", mk(1).name(), s.t)
			}
		}
	}
}

func TestAddedReplicaGetsTraffic(t *testing.T) {
	p := smallParams()
	tr := genTrace(p, 1)
	for _, mk := range allPolicies() {
		res := newSimulation(p, tr, mk(1), &change{at: 60, add: true}).run()
		if len(res.served) != p.replicas+1 || res.served[p.replicas] == 0 {
			t.Errorf("%s: served per replica %v", mk(1).name(), res.served)
		}
	}
}

func TestAffinityBeatsRandomOnCacheHits(t *testing.T) {
	p := smallParams()
	tr := genTrace(p, 1)
	rr := summarize(newSimulation(p, tr, &roundRobin{}, nil).run(), p.warmup, p.duration)
	rg := summarize(newSimulation(p, tr, &ring{label: "r", vnodes: 150, slack: 0.25, rng: rand.New(rand.NewPCG(1, 1))}, nil).run(), p.warmup, p.duration)
	if rg.hit <= rr.hit {
		t.Fatalf("hit rate: ring %.2f, round-robin %.2f", rg.hit, rr.hit)
	}
}

func TestStaticMovementMatchesTheory(t *testing.T) {
	pmf := genTrace(defaultParams(), 1).pmf
	before, after := modOwner(8), modOwner(9)
	if m := measureMovement(pmf, before, after, 1); m.keys < 0.85 {
		t.Errorf("hash mod N moved only %.0f%% of keys when a node joined", m.keys*100)
	}
	rb, ra := ringJoin(8, 150, 1)
	if m := measureMovement(pmf, rb, ra, 1); m.keys < 0.08 || m.keys > 0.15 {
		t.Errorf("the ring moved %.1f%% of keys when a node joined, want about 11%%", m.keys*100)
	}
}
