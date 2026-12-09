package lb

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KYS3K/tensorgate/internal/metrics"
)

func rec(backend string, age, dur time.Duration, now time.Time) Record {
	return Record{Finished: now.Add(-age), Backend: backend, Class: "2xx", Status: 200, Attempts: 1, Duration: dur}
}

func TestJournal_KeepsTheLastNNewestFirst(t *testing.T) {
	now := time.Now()
	j := NewJournal(3)
	for i := 1; i <= 5; i++ {
		j.Add(Record{Finished: now.Add(time.Duration(i) * time.Second), Status: i})
	}
	res := j.Query(Query{}, now.Add(time.Hour))
	if res.Stored != 3 || res.Capacity != 3 || res.Total != 5 || res.Matched != 3 {
		t.Fatalf("stored=%d capacity=%d total=%d matched=%d, want 3 3 5 3", res.Stored, res.Capacity, res.Total, res.Matched)
	}
	var got []int
	for _, r := range res.Records {
		got = append(got, r.Status)
	}
	if want := []int{5, 4, 3}; !equal(got, want) {
		t.Errorf("order = %v, want %v (newest first, 1 and 2 are gone)", got, want)
	}
	if want := now.Add(3 * time.Second); !res.Oldest.Equal(want) {
		t.Errorf("oldest = %v, want %v", res.Oldest, want)
	}
}

func TestJournal_NotFullYet(t *testing.T) {
	j := NewJournal(10)
	if res := j.Query(Query{}, time.Now()); res.Stored != 0 || len(res.Records) != 0 || !res.Oldest.IsZero() {
		t.Errorf("an empty journal answered %+v", res)
	}
	now := time.Now()
	j.Add(rec("a", 0, time.Second, now))
	j.Add(rec("b", 0, time.Second, now))
	if res := j.Query(Query{}, now); res.Stored != 2 || res.Matched != 2 || res.Records[0].Backend != "b" {
		t.Errorf("got %+v", res)
	}
}

func TestJournal_Filters(t *testing.T) {
	now := time.Now()
	j := NewJournal(100)
	j.Add(rec("a", 30*time.Minute, 5*time.Second, now)) // old, slow
	j.Add(rec("a", 4*time.Minute, 100*time.Millisecond, now))
	j.Add(rec("b", 3*time.Minute, 900*time.Millisecond, now))
	failed := rec("b", 2*time.Minute, 2*time.Second, now)
	failed.Class, failed.Status = "5xx", 502
	j.Add(failed)
	j.Add(rec("a", time.Minute, 300*time.Millisecond, now))

	names := func(q Query) string {
		var s []string
		for _, r := range j.Query(q, now).Records {
			s = append(s, r.Backend+"/"+r.Duration.String())
		}
		return strings.Join(s, " ")
	}
	for _, tc := range []struct {
		name string
		q    Query
		want string
	}{
		{"all, newest first", Query{}, "a/300ms b/2s b/900ms a/100ms a/5s"},
		{"since cuts the old one", Query{Since: 10 * time.Minute}, "a/300ms b/2s b/900ms a/100ms"},
		{"backend", Query{Backend: "b"}, "b/2s b/900ms"},
		{"min duration", Query{MinDuration: time.Second}, "b/2s a/5s"},
		{"slowest first", Query{Slowest: true, Since: 10 * time.Minute}, "b/2s b/900ms a/300ms a/100ms"},
		{"filters together", Query{Slowest: true, Backend: "a", Since: 10 * time.Minute}, "a/300ms a/100ms"},
		{"limit", Query{Slowest: true, Limit: 2}, "a/5s b/2s"},
		{"class", Query{Class: "5xx"}, "b/2s"},
		{"class and backend", Query{Class: "2xx", Backend: "a"}, "a/300ms a/100ms a/5s"},
	} {
		if got := names(tc.q); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
	if res := j.Query(Query{Limit: 1}, now); res.Matched != 5 || len(res.Records) != 1 {
		t.Errorf("Matched must count before the limit: matched=%d returned=%d", res.Matched, len(res.Records))
	}
}

func TestJournal_Concurrent(t *testing.T) {
	j := NewJournal(50)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for range 500 {
				j.Add(Record{Finished: time.Now(), Backend: "a", Duration: time.Millisecond})
			}
		}()
		go func() {
			defer wg.Done()
			for range 100 {
				j.Query(Query{Slowest: true, Limit: 5}, time.Now())
			}
		}()
	}
	wg.Wait()
	if res := j.Query(Query{}, time.Now()); res.Total != 4000 || res.Stored != 50 {
		t.Errorf("total=%d stored=%d, want 4000 and 50", res.Total, res.Stored)
	}
}

func equal(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// ---- the handler fills the journal ----

func startJournaled(t *testing.T, cfg Config, ups ...*httptest.Server) (*httptest.Server, *Handler) {
	t.Helper()
	for _, s := range ups {
		u, _ := url.Parse(s.URL)
		cfg.Upstreams = append(cfg.Upstreams, u)
	}
	p, err := NewPool(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	h, err := NewHandler(p, time.Second, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	gw := httptest.NewServer(h)
	t.Cleanup(gw.Close)
	return gw, h
}

// waitJournal waits for n finished requests: the record is written when the handler returns,
// a moment after the client has its response.
func waitJournal(t *testing.T, h *Handler, n uint64) Result {
	t.Helper()
	var res Result
	waitFor(t, "the journal to get its records", func() bool {
		res = h.Requests(Query{})
		return res.Total >= n
	})
	return res
}

func TestJournal_RecordsASuccessfulRequest(t *testing.T) {
	up := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(20 * time.Millisecond)
		_, _ = io.WriteString(w, "ok")
	})
	gw, h := startJournaled(t, Config{}, up)

	post(t, gw.URL, "hello")
	got := waitJournal(t, h, 1).Records[0]

	u, _ := url.Parse(up.URL)
	if got.Backend != u.Host || got.Class != "2xx" || got.Status != 200 || got.Attempts != 1 {
		t.Errorf("got %+v", got)
	}
	if got.Duration < 20*time.Millisecond || got.TTFT < 20*time.Millisecond || got.TTFT > got.Duration {
		t.Errorf("duration=%v ttft=%v, want both >= 20ms and ttft <= duration", got.Duration, got.TTFT)
	}
	if got.Finished.IsZero() {
		t.Error("no finish time")
	}
}

func TestJournal_RecordsTheRetry(t *testing.T) {
	bad := newCounted(t, bad502)
	good := newCounted(t, echo)
	gw, h := startJournaled(t, retryCfg(), bad.Server, good.Server)
	busy2 := backendFor(t, h.p, good.Server)
	busy2.acquire() // bad is the idle one, LOR picks it first
	t.Cleanup(busy2.Release)

	post(t, gw.URL, "x")
	got := waitJournal(t, h, 1).Records[0]

	if bad.hits.Load() != 1 {
		t.Fatalf("bad was hit %d times, the test needs the failed first attempt", bad.hits.Load())
	}
	gu, _ := url.Parse(good.URL)
	if got.Attempts != 2 || got.Backend != gu.Host || got.Class != "2xx" {
		t.Errorf("got %+v, want 2 attempts and the good backend", got)
	}
}

func TestJournal_RecordsNoBackendAndTooBig(t *testing.T) {
	up := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {})
	gw, h := startJournaled(t, Config{MaxBodyBytes: 10}, up)

	post(t, gw.URL, strings.Repeat("x", 100)) // 413
	h.p.Backends()[0].markDead("test")
	post(t, gw.URL, "x") // 503, nobody left

	recs := waitJournal(t, h, 2).Records
	if recs[0].Class != "no_backend" || recs[0].Status != 503 || recs[0].Backend != metrics.LBNoBackend {
		t.Errorf("no backend: got %+v", recs[0])
	}
	if recs[1].Class != "4xx" || recs[1].Status != 413 || recs[1].Backend != metrics.LBNoBackend {
		t.Errorf("too big: got %+v", recs[1])
	}
}

func TestJournal_RecordsACutStreamAsAborted(t *testing.T) {
	up := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "data: one\n\n")
		w.(http.Flusher).Flush()
		conn, _, _ := w.(http.Hijacker).Hijack()
		conn.Close()
	})
	gw, h := startJournaled(t, Config{}, up)

	resp, err := http.Get(gw.URL)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(resp.Body)
	resp.Body.Close()

	got := waitJournal(t, h, 1).Records[0]
	if got.Class != "aborted" || got.Status != 200 {
		t.Errorf("got %+v, want class aborted with the status the client saw", got)
	}
}

func TestJournal_PrefixRoutingRecordsTheRouteAndKey(t *testing.T) {
	up := newUpstream(t, func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, "ok") })
	up2 := newUpstream(t, func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, "ok") })
	gw, h := startJournaled(t, Config{Balancing: BalancingPrefix}, up, up2)

	body := `{"messages":[{"role":"system","content":"` + strings.Repeat("a long shared system prompt ", 100) + `"}]}`
	post(t, gw.URL, body)
	post(t, gw.URL, "not json, no prefix")

	recs := waitJournal(t, h, 2).Records
	if recs[1].Route != metrics.LBRouteHome || !recs[1].HasKey {
		t.Errorf("with a prefix: %+v", recs[1])
	}
	if recs[0].Route != metrics.LBRouteNoKey || recs[0].HasKey {
		t.Errorf("without a prefix: %+v", recs[0])
	}
}

// ---- why a replica is out ----

func TestReplicas_SayWhyADeadOneIsOut(t *testing.T) {
	bad := newCounted(t, bad502)
	good := newCounted(t, echo)
	gw, h := startJournaled(t, Config{PassiveThreshold: 2}, bad.Server, good.Server, newUpstream(t, echo))
	bb := backendFor(t, h.p, bad.Server)
	for _, b := range h.p.Backends() { // only bad is ever picked first
		if b != bb {
			b.acquire()
			t.Cleanup(b.Release)
		}
	}
	for range 2 {
		post(t, gw.URL, "x")
	}
	waitFor(t, "bad to be ejected", func() bool { return !bb.Alive() })

	var s ReplicaState
	for _, r := range h.Replicas() {
		if r.Name == bb.Name {
			s = r
		}
	}
	if s.Alive || s.DeadReason != "2 requests in a row failed" || s.DeadSince.IsZero() {
		t.Errorf("got %+v", s)
	}
	if time.Since(s.DeadSince) > time.Minute {
		t.Errorf("dead since %v is not now", s.DeadSince)
	}

	bb.resurrect()
	for _, r := range h.Replicas() {
		if r.Name == bb.Name && (!r.Alive || r.DeadReason != "" || !r.DeadSince.IsZero() || r.PassiveFails != 0) {
			t.Errorf("after resurrect: %+v", r)
		}
	}
}

func TestReplicas_ProbeFailureReason(t *testing.T) {
	up := newHealthUpstream(t, false)
	p := startChecks(t, healthCfg(), up.URL)
	b := p.Backends()[0]
	waitFor(t, "the probe to kill it", func() bool { return !b.Alive() })
	s := b.state()
	if s.DeadReason != "health probes keep failing" {
		t.Errorf("reason = %q", s.DeadReason)
	}
}

func TestReplicas_URLHasNoCredentials(t *testing.T) {
	u, _ := url.Parse("http://user:secret@example.com:8000")
	b := newBackend(u, Config{})
	if s := b.state(); strings.Contains(s.URL, "secret") {
		t.Errorf("url leaks the password: %q", s.URL)
	}
}

// the record says how the request ended up where it did: the route of the last choice, not the first
func TestJournal_RouteIsTheOneOfTheFinalAttempt(t *testing.T) {
	var first atomic.Bool
	h502 := func(w http.ResponseWriter, r *http.Request) {
		if first.CompareAndSwap(false, true) {
			bad502(w, r)
			return
		}
		echo(w, r)
	}
	a, b := newCounted(t, h502), newCounted(t, h502)
	cfg := retryCfg()
	cfg.Balancing = BalancingPrefix
	gw, h := startJournaled(t, cfg, a.Server, b.Server)

	post(t, gw.URL, `{"messages":[{"role":"system","content":"`+strings.Repeat("a long shared system prompt ", 100)+`"}]}`)
	got := waitJournal(t, h, 1).Records[0]

	if got.Attempts != 2 || got.Route != metrics.LBRouteSpill || got.Class != "2xx" {
		t.Errorf("got %+v, want 2 attempts and route spill: the home upstream failed, the next on the ring answered", got)
	}
}

func BenchmarkJournal_Add(b *testing.B) {
	j := NewJournal(DefaultJournalSize)
	r := Record{Finished: time.Now(), Backend: "a:9001", Route: "home", Class: "2xx", Status: 200, Attempts: 1, Duration: time.Second}
	b.ReportAllocs()
	for b.Loop() {
		j.Add(r)
	}
}

func BenchmarkJournal_AddParallel(b *testing.B) {
	j := NewJournal(DefaultJournalSize)
	r := Record{Finished: time.Now(), Backend: "a:9001", Route: "home", Class: "2xx", Status: 200, Attempts: 1, Duration: time.Second}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			j.Add(r)
		}
	})
}
