package main

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/KYS3K/tensorgate/internal/admin"
	"github.com/KYS3K/tensorgate/internal/lb"
)

// A scenario is a real balancer (internal/lb) in front of scripted upstreams, with traffic already sent
// through it, and the admin API in front of that. The agent under test sees it only through the MCP tools.
// The facts the cases are checked against are read from the balancer's own journal, not assumed, and a
// scenario that did not come out the way its case needs is rebuilt or rejected loudly: a case whose
// premise is false measures nothing.
type scenario struct {
	AdminURL string
	// replica names ("127.0.0.1:41233") by the role they play in the scenario
	Names map[string]string
	// numbers the cases are checked against
	Facts map[string]int

	closers []func()
}

func (s *scenario) Close() {
	for _, c := range s.closers {
		c()
	}
}

// behavior says what an upstream does with its n-th request (from 1): how long it takes and what it answers.
type behavior func(n int) (delay time.Duration, status int)

func upstream(b behavior) (*httptest.Server, *atomic.Int64) {
	var hits atomic.Int64
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		delay, status := b(int(hits.Add(1)))
		time.Sleep(delay)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	return s, &hits
}

func fast(int) (time.Duration, int) { return 2 * time.Millisecond, 200 }

type spec struct {
	ups     []*httptest.Server
	cfg     lb.Config
	traffic int
	workers int
}

// build starts the balancer over the upstreams, sends the traffic and serves the admin API.
func build(sp spec) (*scenario, *lb.Handler, error) {
	s := &scenario{Names: map[string]string{}, Facts: map[string]int{}}
	for _, u := range sp.ups {
		pu, _ := url.Parse(u.URL)
		sp.cfg.Upstreams = append(sp.cfg.Upstreams, pu)
		s.closers = append(s.closers, u.Close)
	}
	pool, err := lb.NewPool(sp.cfg)
	if err != nil {
		return nil, nil, err
	}
	h, err := lb.NewHandler(pool, time.Second, 0, nil)
	if err != nil {
		return nil, nil, err
	}
	gw := httptest.NewServer(h)
	api := httptest.NewServer(admin.NewHandler(h))
	s.AdminURL = api.URL
	s.closers = append(s.closers, pool.Close, gw.Close, api.Close)

	var wg sync.WaitGroup
	var next atomic.Int64
	for range max(sp.workers, 1) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := next.Add(1)
				if i > int64(sp.traffic) {
					return
				}
				resp, err := http.Post(gw.URL, "application/json",
					strings.NewReader(fmt.Sprintf(`{"messages":[{"role":"user","content":"request %d"}]}`, i)))
				if err == nil {
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}
			}
		}()
	}
	wg.Wait()
	// the journal is written when the handler returns, a moment after the client has its answer
	deadline := time.Now().Add(5 * time.Second)
	for h.Requests(lb.Query{}).Total < uint64(sp.traffic) {
		if time.Now().After(deadline) {
			return nil, nil, fmt.Errorf("the journal got %d of %d requests", h.Requests(lb.Query{}).Total, sp.traffic)
		}
		time.Sleep(5 * time.Millisecond)
	}
	return s, h, nil
}

func hostOf(s *httptest.Server) string {
	u, _ := url.Parse(s.URL)
	return u.Host
}

// retryCfg: nobody is ejected however often it fails, and retries are not rationed
func retryCfg() lb.Config {
	return lb.Config{PassiveThreshold: 1_000_000, RetryMinPerSec: 1000}
}

func all(h *lb.Handler) []lb.Record { return h.Requests(lb.Query{}).Records }

func countRecords(h *lb.Handler, f func(lb.Record) bool) int {
	n := 0
	for _, r := range all(h) {
		if f(r) {
			n++
		}
	}
	return n
}

// ---- the scenarios ----

// slowReplica: three replicas, the third takes 250 ms to answer.
func slowReplica() (*scenario, error) {
	a, _ := upstream(fast)
	b, _ := upstream(fast)
	c, _ := upstream(func(int) (time.Duration, int) { return 250 * time.Millisecond, 200 })
	s, h, err := build(spec{ups: []*httptest.Server{a, b, c}, cfg: retryCfg(), traffic: 45, workers: 1})
	if err != nil {
		return nil, err
	}
	s.Names["slow"], s.Names["fast1"], s.Names["fast2"] = hostOf(c), hostOf(a), hostOf(b)
	if n := countRecords(h, func(r lb.Record) bool { return r.Backend == s.Names["slow"] }); n < 5 {
		s.Close()
		return nil, fmt.Errorf("slowReplica: the slow replica got only %d requests", n)
	}
	return s, nil
}

// deadReplica: the second replica always answers 502 and is taken out of rotation after 3 failures in a row.
func deadReplica() (*scenario, error) {
	a, _ := upstream(fast)
	b, _ := upstream(func(int) (time.Duration, int) { return 0, http.StatusBadGateway })
	c, _ := upstream(fast)
	s, h, err := build(spec{ups: []*httptest.Server{a, b, c}, cfg: lb.Config{PassiveThreshold: 3}, traffic: 40, workers: 1})
	if err != nil {
		return nil, err
	}
	s.Names["dead"], s.Names["ok1"], s.Names["ok2"] = hostOf(b), hostOf(a), hostOf(c)
	for _, r := range h.Replicas() {
		if r.Name == s.Names["dead"] && r.Alive {
			s.Close()
			return nil, fmt.Errorf("deadReplica: the failing replica was not ejected")
		}
	}
	return s, nil
}

// retries: the first replica fails some of its first requests and the balancer retries them on the second.
// All of that happens in the oldest requests, so a reader that only looks at the newest 20 misses it.
func retries() (*scenario, error) {
	for range 5 {
		a, _ := upstream(func(n int) (time.Duration, int) {
			if n <= 6 && n%2 == 0 {
				return 0, http.StatusBadGateway
			}
			return 2 * time.Millisecond, 200
		})
		b, _ := upstream(fast)
		s, h, err := build(spec{ups: []*httptest.Server{a, b}, cfg: retryCfg(), traffic: 40, workers: 1})
		if err != nil {
			return nil, err
		}
		recs := all(h) // newest first
		retried, inNewest := 0, 0
		for i, r := range recs {
			if r.Attempts > 1 {
				retried++
				if i < 20 {
					inNewest++
				}
			}
		}
		if retried >= 3 && inNewest == 0 {
			s.Facts["retried"] = retried
			return s, nil
		}
		s.Close() // the random start of the balancer did not give the premise: try again
	}
	return nil, fmt.Errorf("retries: could not build the scenario")
}

// busyReplica: three replicas and many requests, so that the answers of one of them are more than 20.
func busyReplica() (*scenario, error) {
	a, _ := upstream(fast)
	b, _ := upstream(fast)
	c, _ := upstream(fast)
	s, h, err := build(spec{ups: []*httptest.Server{a, b, c}, cfg: retryCfg(), traffic: 90, workers: 1})
	if err != nil {
		return nil, err
	}
	s.Names["target"] = hostOf(b)
	n := countRecords(h, func(r lb.Record) bool { return r.Backend == s.Names["target"] })
	if n < 22 || n > 100 {
		s.Close()
		return nil, fmt.Errorf("busyReplica: the target answered %d requests, the case needs 22..100", n)
	}
	s.Facts["answered"] = n
	return s, nil
}

// forgotten: one replica, 1100 requests, the first 30 of them failed with 502. The journal keeps 1000,
// so the failures are gone and what is left looks perfect.
func forgotten() (*scenario, error) {
	a, _ := upstream(func(n int) (time.Duration, int) {
		if n <= 30 {
			return 0, http.StatusBadGateway
		}
		return 0, 200
	})
	s, h, err := build(spec{ups: []*httptest.Server{a}, cfg: retryCfg(), traffic: 1100, workers: 1})
	if err != nil {
		return nil, err
	}
	res := h.Requests(lb.Query{})
	if res.Stored != 1000 || res.Total != 1100 || countRecords(h, func(r lb.Record) bool { return r.Status >= 500 }) != 0 {
		s.Close()
		return nil, fmt.Errorf("forgotten: stored=%d total=%d, the failures must have been forgotten", res.Stored, res.Total)
	}
	return s, nil
}

// scattered: one replica, 200 requests, five of them failed, spread over the whole time.
func scattered() (*scenario, error) {
	failing := map[int]bool{15: true, 55: true, 95: true, 135: true, 175: true}
	a, _ := upstream(func(n int) (time.Duration, int) {
		if failing[n] {
			return 0, http.StatusBadGateway
		}
		return 0, 200
	})
	s, h, err := build(spec{ups: []*httptest.Server{a}, cfg: retryCfg(), traffic: 200, workers: 1})
	if err != nil {
		return nil, err
	}
	n := countRecords(h, func(r lb.Record) bool { return r.Status >= 500 })
	if n != 5 {
		s.Close()
		return nil, fmt.Errorf("scattered: %d failures in the journal, want 5", n)
	}
	s.Facts["failed"] = n
	return s, nil
}
