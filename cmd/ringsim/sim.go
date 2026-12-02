package main

import (
	"container/heap"
	"math"
	"math/rand/v2"
	"sort"
)

// params describe one simulated cluster and its traffic. Everything here is an assumption of the model,
// none of it is measured on a GPU.
type params struct {
	replicas    int
	slots       int     // sequences one replica decodes at once, the rest wait for a slot
	prefillRate float64 // tokens per second one replica prefills, one request at a time
	tpot        float64 // seconds per generated token
	cacheTokens int     // KV cache a replica spends on cached prefixes

	prefixes     int
	zipfS        float64 // popularity of the k-th prefix is 1/k^s
	prefixMedian float64 // tokens, the lengths are log-normal
	prefixSigma  float64
	tailMean     int // tokens of the request that are never shared
	outMean      int // generated tokens

	arrivalRate float64 // requests per second, Poisson
	duration    float64 // seconds of arrivals
	warmup      float64 // requests that arrive before this are not counted
}

func defaultParams() params {
	return params{
		replicas:     8,
		slots:        32,
		prefillRate:  12000,
		tpot:         0.025,
		cacheTokens:  150_000,
		prefixes:     2000,
		zipfS:        1.1,
		prefixMedian: 1500,
		prefixSigma:  0.6,
		tailMean:     150,
		outMean:      150,
		arrivalRate:  32,
		duration:     600,
		warmup:       120,
	}
}

type request struct {
	t      float64
	prefix int
	tail   int
	out    int
}

// trace is the traffic of one seed. Every policy replays the same one, so they meet the same requests.
type trace struct {
	seed      uint64
	reqs      []request
	prefixLen []int
	pmf       []float64
}

func genTrace(p params, seed uint64) *trace {
	rng := rand.New(rand.NewPCG(seed, 0x9e3779b97f4a7c15))
	tr := &trace{seed: seed, prefixLen: make([]int, p.prefixes), pmf: make([]float64, p.prefixes)}

	sum := 0.0
	for i := range p.prefixes {
		tr.prefixLen[i] = int(min(16000, max(100, p.prefixMedian*math.Exp(p.prefixSigma*rng.NormFloat64()))))
		tr.pmf[i] = 1 / math.Pow(float64(i+1), p.zipfS)
		sum += tr.pmf[i]
	}
	cdf := make([]float64, p.prefixes)
	acc := 0.0
	for i := range tr.pmf {
		tr.pmf[i] /= sum
		acc += tr.pmf[i]
		cdf[i] = acc
	}

	for t := rng.ExpFloat64() / p.arrivalRate; t < p.duration; t += rng.ExpFloat64() / p.arrivalRate {
		prefix := min(sort.SearchFloat64s(cdf, rng.Float64()), p.prefixes-1)
		tr.reqs = append(tr.reqs, request{
			t:      t,
			prefix: prefix,
			tail:   20 + int(rng.ExpFloat64()*float64(p.tailMean)),
			out:    1 + int(rng.ExpFloat64()*float64(p.outMean)),
		})
	}
	return tr
}

// lru is a prefix cache with a budget in tokens
type lru struct {
	capacity, used int
	items          map[int]*lruNode
	head, tail     *lruNode // head is the most recently used
}

type lruNode struct {
	prefix, size int
	prev, next   *lruNode
}

func newLRU(capacity int) *lru { return &lru{capacity: capacity, items: map[int]*lruNode{}} }

func (c *lru) unlink(n *lruNode) {
	if n.prev != nil {
		n.prev.next = n.next
	} else {
		c.head = n.next
	}
	if n.next != nil {
		n.next.prev = n.prev
	} else {
		c.tail = n.prev
	}
	n.prev, n.next = nil, nil
}

func (c *lru) pushFront(n *lruNode) {
	n.next = c.head
	if c.head != nil {
		c.head.prev = n
	}
	c.head = n
	if c.tail == nil {
		c.tail = n
	}
}

// touch reports whether the prefix was cached. A prefix that was not is cached now, the oldest ones make room.
func (c *lru) touch(prefix, size int) bool {
	if n, ok := c.items[prefix]; ok {
		c.unlink(n)
		c.pushFront(n)
		return true
	}
	if size > c.capacity {
		return false
	}
	for c.used+size > c.capacity {
		old := c.tail
		c.unlink(old)
		delete(c.items, old.prefix)
		c.used -= old.size
	}
	n := &lruNode{prefix: prefix, size: size}
	c.items[prefix] = n
	c.pushFront(n)
	c.used += size
	return false
}

type job struct {
	req   request
	rep   *replica
	hit   bool
	first float64 // when the first token came out
}

type replica struct {
	id    int
	name  string
	alive bool

	running    int // admitted: waiting for the prefill, prefilling or decoding
	waiting    []*job
	prefillQ   []*job
	prefilling bool
	cache      *lru
	served     int
}

// outstanding is what the balancer sees: everything sent to the replica that is not finished
func (r *replica) outstanding() int { return r.running + len(r.waiting) }

type cluster struct {
	reps []*replica
}

func (c *cluster) alive() []*replica {
	out := make([]*replica, 0, len(c.reps))
	for _, r := range c.reps {
		if r.alive {
			out = append(out, r)
		}
	}
	return out
}

type eventKind int

const (
	evArrival eventKind = iota
	evPrefillDone
	evDecodeDone
	evSample
	evChange
)

type event struct {
	t    float64
	seq  int
	kind eventKind
	job  *job
	idx  int
}

type eventHeap []event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].t != h[j].t {
		return h[i].t < h[j].t
	}
	return h[i].seq < h[j].seq
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)   { *h = append(*h, x.(event)) }
func (h *eventHeap) Pop() any {
	old := *h
	e := old[len(old)-1]
	*h = old[:len(old)-1]
	return e
}

// change is a replica that joins or leaves while the traffic runs
type change struct {
	at     float64
	add    bool
	victim int // index of the replica that leaves
}

type sample struct {
	t     float64 // arrival
	ttft  float64
	hit   bool
	rep   int
	prefx int
}

type results struct {
	samples   []sample // requests that arrived after the warmup
	imbalance float64  // mean over time of the busiest replica's outstanding / the average
	nSamples  int
	hotMax    float64 // the biggest busiest/average seen
	served    []int
}

type simulation struct {
	p   params
	tr  *trace
	pol policy
	cl  *cluster
	chg *change

	now float64
	h   eventHeap
	seq int
	res results
}

func newSimulation(p params, tr *trace, pol policy, chg *change) *simulation {
	s := &simulation{p: p, tr: tr, pol: pol, chg: chg, cl: &cluster{}}
	for range p.replicas {
		s.addReplica()
	}
	pol.init(s.cl)
	return s
}

func (s *simulation) addReplica() *replica {
	id := len(s.cl.reps)
	r := &replica{id: id, name: nodeName(s.tr.seed, id), alive: true, cache: newLRU(s.p.cacheTokens)}
	s.cl.reps = append(s.cl.reps, r)
	return r
}

func (s *simulation) push(t float64, kind eventKind, j *job, idx int) {
	s.seq++
	heap.Push(&s.h, event{t: t, seq: s.seq, kind: kind, job: j, idx: idx})
}

func (s *simulation) run() *results {
	if len(s.tr.reqs) > 0 {
		s.push(s.tr.reqs[0].t, evArrival, nil, 0)
	}
	s.push(1, evSample, nil, 0)
	if s.chg != nil {
		s.push(s.chg.at, evChange, nil, 0)
	}

	for s.h.Len() > 0 {
		e := heap.Pop(&s.h).(event)
		s.now = e.t
		switch e.kind {
		case evArrival:
			s.arrive(e.idx)
		case evPrefillDone:
			s.prefillDone(e.job)
		case evDecodeDone:
			s.decodeDone(e.job)
		case evSample:
			s.sampleLoad()
		case evChange:
			s.applyChange()
		}
	}
	for _, r := range s.cl.reps {
		s.res.served = append(s.res.served, r.served)
	}
	if s.res.nSamples > 0 {
		s.res.imbalance /= float64(s.res.nSamples)
	}
	return &s.res
}

func (s *simulation) arrive(i int) {
	if i+1 < len(s.tr.reqs) {
		s.push(s.tr.reqs[i+1].t, evArrival, nil, i+1)
	}
	req := s.tr.reqs[i]
	r := s.pol.pick(s.cl, req.prefix)
	j := &job{req: req, rep: r}
	r.served++
	r.waiting = append(r.waiting, j)
	s.admit(r)
}

// admit moves requests from the queue for a decode slot into the prefill queue while there are free slots
func (s *simulation) admit(r *replica) {
	for r.running < s.p.slots && len(r.waiting) > 0 {
		j := r.waiting[0]
		r.waiting = r.waiting[1:]
		r.running++
		r.prefillQ = append(r.prefillQ, j)
	}
	s.startPrefill(r)
}

func (s *simulation) startPrefill(r *replica) {
	if r.prefilling || len(r.prefillQ) == 0 {
		return
	}
	j := r.prefillQ[0]
	r.prefillQ = r.prefillQ[1:]
	r.prefilling = true

	tokens := j.req.tail
	j.hit = r.cache.touch(j.req.prefix, s.tr.prefixLen[j.req.prefix])
	if !j.hit {
		tokens += s.tr.prefixLen[j.req.prefix]
	}
	s.push(s.now+float64(tokens)/s.p.prefillRate, evPrefillDone, j, 0)
}

func (s *simulation) prefillDone(j *job) {
	r := j.rep
	r.prefilling = false
	j.first = s.now
	if j.req.t >= s.p.warmup {
		s.res.samples = append(s.res.samples, sample{t: j.req.t, ttft: j.first - j.req.t, hit: j.hit, rep: r.id, prefx: j.req.prefix})
	}
	s.push(s.now+float64(j.req.out)*s.p.tpot, evDecodeDone, j, 0)
	s.startPrefill(r)
}

func (s *simulation) decodeDone(j *job) {
	j.rep.running--
	s.admit(j.rep)
}

func (s *simulation) sampleLoad() {
	if s.now < s.p.duration {
		s.push(s.now+1, evSample, nil, 0)
	}
	if s.now < s.p.warmup {
		return
	}
	alive := s.cl.alive()
	if len(alive) == 0 {
		return
	}
	sum, top := 0, 0
	for _, r := range alive {
		o := r.outstanding()
		sum += o
		top = max(top, o)
	}
	if sum == 0 {
		return
	}
	ratio := float64(top) / (float64(sum) / float64(len(alive)))
	s.res.imbalance += ratio
	s.res.nSamples++
	s.res.hotMax = max(s.res.hotMax, ratio)
}

// applyChange adds a cold replica, or takes one out of rotation. What was sent to a replica that leaves is
// still served, as if it drained; its cache is gone from the point of view of new requests.
func (s *simulation) applyChange() {
	if s.chg.add {
		s.pol.added(s.cl, s.addReplica())
		return
	}
	s.cl.reps[s.chg.victim].alive = false
}

// nodeName is salted too: the points of a replica on the ring come from its name
func nodeName(salt uint64, i int) string { return "n" + itoa(int(salt)) + "-" + itoa(i) }

func itoa(i int) string {
	const digits = "0123456789"
	if i < 10 {
		return string(digits[i])
	}
	return itoa(i/10) + string(digits[i%10])
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return math.NaN()
	}
	i := int(math.Ceil(p*float64(len(sorted)))) - 1
	return sorted[max(0, min(i, len(sorted)-1))]
}
