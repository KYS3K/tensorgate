package lb

import (
	"cmp"
	"slices"
	"sync"
	"time"
)

// DefaultJournalSize is how many finished requests the handler remembers.
const DefaultJournalSize = 1000

// Record is what the balancer remembers about one finished request.
// It holds metadata only: never the body, the prompt or any header, because the journal is read by
// tools whose output ends up in the context of an AI agent, and a client controls everything it sends.
type Record struct {
	Finished time.Time
	Backend  string // the upstream that answered last, metrics.LBNoBackend if none was reached
	Route    string // metrics.LBRoute* of the last choice, empty in least-outstanding mode
	Class    string // the class of the lb_requests_total metric: 2xx, 5xx, aborted, no_backend...
	Status   int    // 0 if nothing was written
	Attempts int    // upstreams tried, more than 1 means retries
	Duration time.Duration
	TTFT     time.Duration // 0 if no byte was written
	Key      uint64        // prefix ring key, valid when HasKey
	HasKey   bool
}

// Journal is a fixed-size ring of the last finished requests, safe for concurrent use.
// Add is on the request path: one short critical section, no allocation.
type Journal struct {
	mu    sync.Mutex
	buf   []Record
	next  int    // where the next record goes
	n     int    // records stored, up to len(buf)
	total uint64 // records ever added
}

func NewJournal(size int) *Journal {
	if size <= 0 {
		size = DefaultJournalSize
	}
	return &Journal{buf: make([]Record, size)}
}

func (j *Journal) Add(r Record) {
	j.mu.Lock()
	j.buf[j.next] = r
	j.next = (j.next + 1) % len(j.buf)
	if j.n < len(j.buf) {
		j.n++
	}
	j.total++
	j.mu.Unlock()
}

// Classes are the values of Record.Class, the same as the class label of the lb_requests_total metric.
var Classes = []string{"2xx", "3xx", "4xx", "5xx", "aborted", "canceled", "no_backend"}

// Query selects records. The zero value matches everything, newest first, without a limit.
type Query struct {
	Since       time.Duration // 0 = no time limit
	Backend     string        // "" = any
	Class       string        // "" = any, else one of Classes
	MinDuration time.Duration
	Slowest     bool // longest first instead of newest first
	Limit       int  // 0 = no limit
}

// Result is the answer to a Query plus what is needed to read it honestly: the journal only reaches back
// as far as its size, so "nothing in the last hour" can mean "the last hour is gone".
type Result struct {
	Records  []Record  // at most Limit
	Matched  int       // records that matched, before Limit
	Stored   int       // records in the journal now
	Capacity int       // size of the journal
	Oldest   time.Time // the oldest stored record, zero if empty
	Total    uint64    // requests finished since start
}

func (j *Journal) Query(q Query, now time.Time) Result {
	var cutoff time.Time
	if q.Since > 0 {
		cutoff = now.Add(-q.Since)
	}

	j.mu.Lock()
	res := Result{Stored: j.n, Capacity: len(j.buf), Total: j.total}
	var matched []Record
	for i := range j.n { // newest first: next-1 is the newest
		r := j.buf[(j.next-1-i+len(j.buf))%len(j.buf)]
		if i == j.n-1 {
			res.Oldest = r.Finished
		}
		if !cutoff.IsZero() && r.Finished.Before(cutoff) {
			continue
		}
		if q.Backend != "" && r.Backend != q.Backend {
			continue
		}
		if q.Class != "" && r.Class != q.Class {
			continue
		}
		if r.Duration < q.MinDuration {
			continue
		}
		matched = append(matched, r)
	}
	j.mu.Unlock()

	if q.Slowest {
		slices.SortStableFunc(matched, func(a, b Record) int { return cmp.Compare(b.Duration, a.Duration) })
	}
	res.Matched = len(matched)
	if q.Limit > 0 && len(matched) > q.Limit {
		matched = matched[:q.Limit]
	}
	res.Records = matched
	return res
}
