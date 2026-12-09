// Package lb balances multiple backends by LUFO, run health checks, kills failing backends
package lb

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/KYS3K/tensorgate/internal/metrics"
	"github.com/KYS3K/tensorgate/internal/retryafter"
)

const noBackend = metrics.LBNoBackend

type Handler struct {
	p          *Pool
	retryAfter time.Duration
	jitter     time.Duration
	metrics    *metrics.Metrics // nil disables metrics
	journal    *Journal
}

var _ http.Handler = (*Handler)(nil)

func NewHandler(p *Pool, retryAfter, jitter time.Duration, m *metrics.Metrics) (*Handler, error) {
	if retryAfter <= 0 {
		return nil, errors.New("lb: retryAfter must be > 0")
	}
	if jitter < 0 {
		return nil, errors.New("lb: jitter must be >= 0")
	}
	if p == nil {
		return nil, errors.New("lb: pool cannot be nil")
	}
	for _, b := range p.backends {
		m.TrackBackend(b.Name, b.Alive, b.InFlight)
	}

	return &Handler{
		p:          p,
		retryAfter: retryAfter,
		jitter:     jitter,
		metrics:    m,
		journal:    NewJournal(DefaultJournalSize),
	}, nil
}

// Replicas is the current state of every upstream, in the order they were configured.
func (h *Handler) Replicas() []ReplicaState {
	bs := h.p.Backends()
	out := make([]ReplicaState, len(bs))
	for i, b := range bs {
		out[i] = b.state()
	}
	return out
}

// Requests answers a query over the last finished requests, see Journal.
func (h *Handler) Requests(q Query) Result {
	return h.journal.Query(q, time.Now())
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()

	body, status := readBody(w, r, h.p.maxBody)
	if status != 0 {
		http.Error(w, http.StatusText(status), status)
		h.metrics.LBRequestDone(noBackend, "4xx")
		h.journal.Add(Record{Finished: time.Now(), Backend: noBackend, Class: "4xx", Status: status, Duration: time.Since(start)})
		return
	}

	h.p.budget.deposit()

	key, hasKey := h.p.routeKey(body)
	b, route := h.p.pickFor(key, hasKey, nil)
	if route != "" {
		h.metrics.LBRoute(route)
	}
	if b == nil {
		h.unavailable(w)
		h.metrics.LBRequestDone(noBackend, "no_backend")
		h.journal.Add(Record{
			Finished: time.Now(), Backend: noBackend, Route: route, Class: "no_backend",
			Status: http.StatusServiceUnavailable, Duration: time.Since(start), Key: key, HasKey: hasKey,
		})
		return
	}

	var rec *recorder
	finished := false
	attempts := 1
	// deferred: ReverseProxy panics with ErrAbortHandler when a stream is cut mid-response
	defer func() {
		c := class(rec.status, finished)
		h.metrics.LBRequestDone(b.Name, c)
		if rec.wrote && rec.status/100 == 2 {
			h.metrics.ObserveLBTTFT(b.URL.Host, rec.ttft)
		}
		h.journal.Add(Record{
			Finished: time.Now(), Backend: b.Name, Route: route, Class: c, Status: rec.status,
			Attempts: attempts, Duration: time.Since(start), TTFT: rec.ttft, Key: key, HasKey: hasKey,
		})
	}()

	var buf [4]*Backend
	tried := append(buf[:0], b)
	for {
		a := &attempt{eligible: len(tried) < h.p.maxAttempts && h.p.otherAlive(tried)}
		rec = newRecorder(w, start)
		h.try(b, rec, r, body, a)

		if a.denied {
			h.metrics.LBRetryBudgetExhausted()
		}
		if !a.retry || r.Context().Err() != nil {
			break
		}
		next, nextRoute := h.p.pickFor(key, hasKey, tried)
		if nextRoute != "" {
			h.metrics.LBRoute(nextRoute)
		}
		if next == nil {
			h.unavailable(rec)
			break
		}
		b, route = next, nextRoute
		tried = append(tried, b)
		attempts = len(tried)
		h.metrics.LBRetry()
	}
	finished = true
}

func (h *Handler) try(b *Backend, w http.ResponseWriter, r *http.Request, body []byte, a *attempt) {
	defer b.Release()
	r = r.WithContext(withAttempt(r.Context(), a))
	if body != nil {
		r.Body = io.NopCloser(bytes.NewReader(body))
		r.ContentLength = int64(len(body))
	}
	b.proxy.ServeHTTP(w, r)
}

func (h *Handler) unavailable(w http.ResponseWriter) {
	w.Header().Set("Retry-After", retryafter.Format(h.retryAfter, h.jitter))
	http.Error(w, "service unavailable", http.StatusServiceUnavailable)
}

func readBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, int) {
	if r.Body == nil || r.Body == http.NoBody {
		return nil, 0
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			return nil, http.StatusRequestEntityTooLarge
		}
		return nil, http.StatusBadRequest
	}
	return body, 0
}
