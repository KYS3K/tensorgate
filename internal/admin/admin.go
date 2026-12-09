// Package admin is the read-only view of a running gateway: what its upstreams look like now and what
// happened to the last requests. It is for people and for tools (cmd/tensorgate-mcp), so every error
// says what was wrong and what would be right: the reader may be a model that gets one more try.
//
// There is no way to change anything through it, on purpose. Serve it on a loopback or otherwise private
// address (-admin-addr): it shows internals, and it is not authenticated.
package admin

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/KYS3K/tensorgate/internal/admin/adminapi"
	"github.com/KYS3K/tensorgate/internal/lb"
	"github.com/KYS3K/tensorgate/internal/metrics"
)

// Source is what the gateway has to offer, *lb.Handler implements it.
type Source interface {
	Replicas() []lb.ReplicaState
	Requests(q lb.Query) lb.Result
}

func NewHandler(src Source) http.Handler {
	h := &handler{src: src}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /admin/replicas", h.replicas)
	mux.HandleFunc("GET /admin/requests", h.requests)
	return mux
}

type handler struct{ src Source }

func (h *handler) replicas(w http.ResponseWriter, r *http.Request) {
	states := h.src.Replicas()
	out := make([]adminapi.ReplicaView, len(states))
	for i, s := range states {
		out[i] = adminapi.ReplicaView{
			Name: s.Name, URL: s.URL, Alive: s.Alive, InFlight: s.InFlight,
			PassiveFails: s.PassiveFails, DeadReason: s.DeadReason,
		}
		if !s.DeadSince.IsZero() {
			t := s.DeadSince
			out[i].DeadSince = &t
		}
	}
	writeJSON(w, http.StatusOK, adminapi.ReplicasView{Now: time.Now(), Replicas: out})
}

var requestParams = []string{"since", "backend", "class", "min_duration_ms", "sort", "limit"}

func (h *handler) requests(w http.ResponseWriter, r *http.Request) {
	q, err := h.parseQuery(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, adminapi.ErrorView{Error: err.Error()})
		return
	}
	res := h.src.Requests(q)

	view := adminapi.RequestsView{
		Matched: res.Matched, Returned: len(res.Records), Stored: res.Stored,
		Now: time.Now(), Capacity: res.Capacity, Total: res.Total, Requests: make([]adminapi.RequestView, len(res.Records)),
	}
	if !res.Oldest.IsZero() {
		t := res.Oldest
		view.Oldest = &t
	}
	for i, rec := range res.Records {
		v := adminapi.RequestView{
			Finished: rec.Finished, Backend: rec.Backend, Route: rec.Route, Class: rec.Class,
			Status: rec.Status, Attempts: rec.Attempts, DurationMS: ms(rec.Duration),
		}
		if rec.TTFT > 0 {
			t := ms(rec.TTFT)
			v.TTFTMS = &t
		}
		if rec.HasKey {
			v.PrefixKey = fmt.Sprintf("%016x", rec.Key)
		}
		view.Requests[i] = v
	}
	writeJSON(w, http.StatusOK, view)
}

func (h *handler) parseQuery(r *http.Request) (lb.Query, error) {
	vals := r.URL.Query()
	for name := range vals {
		if !slices.Contains(requestParams, name) {
			return lb.Query{}, fmt.Errorf("unknown parameter %q: the parameters are %s", name, strings.Join(requestParams, ", "))
		}
	}
	q := lb.Query{Since: adminapi.DefaultSince, Limit: adminapi.DefaultLimit}

	if v := vals.Get("since"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 || d > adminapi.MaxSince {
			return q, fmt.Errorf("since: expected a duration like \"10m\" or \"2h\" between 1s and %v, got %q", adminapi.MaxSince, v)
		}
		q.Since = d
	}
	if v := vals.Get("min_duration_ms"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return q, fmt.Errorf("min_duration_ms: expected a whole number of milliseconds like 500, got %q", v)
		}
		q.MinDuration = time.Duration(n) * time.Millisecond
	}
	if v := vals.Get("class"); v != "" {
		if !slices.Contains(lb.Classes, v) {
			return q, fmt.Errorf("class: expected one of %s, got %q (5xx = an error answer, aborted = a stream cut after it started)",
				strings.Join(lb.Classes, ", "), v)
		}
		q.Class = v
	}
	switch v := vals.Get("sort"); v {
	case "", "recent":
	case "slowest":
		q.Slowest = true
	default:
		return q, fmt.Errorf("sort: expected \"recent\" or \"slowest\", got %q", v)
	}
	if v := vals.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > adminapi.MaxLimit {
			return q, fmt.Errorf("limit: expected a whole number from 1 to %d, got %q", adminapi.MaxLimit, v)
		}
		q.Limit = n
	}
	if v := vals.Get("backend"); v != "" {
		names := []string{metrics.LBNoBackend}
		for _, s := range h.src.Replicas() {
			names = append(names, s.Name)
		}
		if !slices.Contains(names, v) {
			return q, fmt.Errorf("backend: no upstream named %q, known names are %s (%q means the request never reached an upstream)",
				v, strings.Join(names, ", "), metrics.LBNoBackend)
		}
		q.Backend = v
	}
	return q, nil
}

func ms(d time.Duration) float64 {
	return float64(d.Microseconds()/100) / 10 // 0.1 ms is plenty
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
