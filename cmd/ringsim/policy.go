package main

import (
	"encoding/binary"
	"math"
	"math/rand/v2"

	"github.com/KYS3K/tensorgate/internal/hashring"
)

// policy chooses the replica for a request. The ones that hash route by the prompt prefix, the others do not look at it.
type policy interface {
	name() string
	init(c *cluster)
	added(c *cluster, r *replica)
	pick(c *cluster, prefix int) *replica
}

// prefixKey is where a prefix lies on the ring. The salt stands for "another hash function": every seed
// gets its own, so that one lucky or unlucky layout of the hot prefixes does not decide the result.
func prefixKey(prefix int, salt uint64) uint64 {
	var b [16]byte
	binary.LittleEndian.PutUint64(b[:8], uint64(prefix))
	binary.LittleEndian.PutUint64(b[8:], salt)
	return hashring.Hash(b[:])
}

type roundRobin struct{ n int }

func (p *roundRobin) name() string             { return "round-robin" }
func (p *roundRobin) init(*cluster)            {}
func (p *roundRobin) added(*cluster, *replica) {}
func (p *roundRobin) pick(c *cluster, _ int) *replica {
	alive := c.alive()
	p.n++
	return alive[p.n%len(alive)]
}

// uniformRandom picks any replica that is alive
type uniformRandom struct{ rng *rand.Rand }

func (p *uniformRandom) name() string             { return "random" }
func (p *uniformRandom) init(*cluster)            {}
func (p *uniformRandom) added(*cluster, *replica) {}
func (p *uniformRandom) pick(c *cluster, _ int) *replica {
	alive := c.alive()
	return alive[p.rng.IntN(len(alive))]
}

// leastOutstanding is what the gateway does without prefix routing
type leastOutstanding struct{ rng *rand.Rand }

func (p *leastOutstanding) name() string             { return "least-outstanding" }
func (p *leastOutstanding) init(*cluster)            {}
func (p *leastOutstanding) added(*cluster, *replica) {}
func (p *leastOutstanding) pick(c *cluster, _ int) *replica {
	return leastLoaded(c.alive(), p.rng)
}

func leastLoaded(alive []*replica, rng *rand.Rand) *replica {
	var best *replica
	ties := 0
	for _, r := range alive {
		switch {
		case best == nil || r.outstanding() < best.outstanding():
			best, ties = r, 1
		case r.outstanding() == best.outstanding():
			ties++
			if rng.IntN(ties) == 0 {
				best = r
			}
		}
	}
	return best
}

// hashMod is hash(key) % N over the replicas that are alive
type hashMod struct{ salt uint64 }

func (p *hashMod) name() string             { return "hash mod N" }
func (p *hashMod) init(*cluster)            {}
func (p *hashMod) added(*cluster, *replica) {}
func (p *hashMod) pick(c *cluster, prefix int) *replica {
	alive := c.alive()
	return alive[prefixKey(prefix, p.salt)%uint64(len(alive))]
}

// ring is the consistent hash ring of internal/hashring. With slack >= 0 it is the ring with bounded loads,
// with the same cap as the gateway: ceil((1+slack) * (outstanding+1) / alive). A dead replica stays on the ring.
type ring struct {
	label  string
	vnodes int
	slack  float64 // < 0: no bound
	salt   uint64
	r      *hashring.Ring
	byName map[string]*replica
	rng    *rand.Rand
}

func (p *ring) name() string { return p.label }

func (p *ring) init(c *cluster) {
	p.r = hashring.New(p.vnodes)
	p.byName = map[string]*replica{}
	for _, r := range c.reps {
		p.added(c, r)
	}
}

func (p *ring) added(_ *cluster, r *replica) {
	p.byName[r.name] = r
	p.r.Add(r.name)
}

func (p *ring) pick(c *cluster, prefix int) *replica {
	limit := math.MaxInt
	if p.slack >= 0 {
		total, alive := 0, 0
		for _, r := range c.reps {
			if r.alive {
				alive++
				total += r.outstanding()
			}
		}
		limit = int(math.Ceil((1 + p.slack) * float64(total+1) / float64(alive)))
	}
	name, ok := p.r.GetBounded(prefixKey(prefix, p.salt), func(name string) bool {
		r := p.byName[name]
		return r.alive && r.outstanding()+1 <= limit
	})
	if !ok {
		return leastLoaded(c.alive(), p.rng)
	}
	return p.byName[name]
}
