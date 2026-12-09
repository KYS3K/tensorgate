package admin

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/KYS3K/tensorgate/internal/admin/adminapi"
	"github.com/KYS3K/tensorgate/internal/lb"
)

type fake struct {
	replicas []lb.ReplicaState
	records  []lb.Record
	got      lb.Query
}

func (f *fake) Replicas() []lb.ReplicaState { return f.replicas }
func (f *fake) Requests(q lb.Query) lb.Result {
	f.got = q
	return lb.Result{Records: f.records, Matched: 340, Stored: 1000, Capacity: 1000, Total: 5000, Oldest: time.Unix(1000, 0)}
}

func get(t *testing.T, h http.Handler, target string) (int, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", target, nil))
	b, _ := io.ReadAll(rec.Result().Body)
	return rec.Code, string(b)
}

func TestReplicas(t *testing.T) {
	since := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	f := &fake{replicas: []lb.ReplicaState{
		{Name: "a:9001", URL: "http://a:9001", Alive: true, InFlight: 3},
		{Name: "b:9002", URL: "http://b:9002", DeadReason: "3 requests in a row failed", DeadSince: since, PassiveFails: 3},
	}}
	code, body := get(t, NewHandler(f), "/admin/replicas")
	if code != 200 {
		t.Fatalf("status %d: %s", code, body)
	}
	var got struct{ Replicas []adminapi.ReplicaView }
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatal(err)
	}
	a, b := got.Replicas[0], got.Replicas[1]
	if !a.Alive || a.InFlight != 3 || a.DeadSince != nil || a.DeadReason != "" {
		t.Errorf("alive replica: %+v", a)
	}
	if b.Alive || b.DeadReason != "3 requests in a row failed" || b.DeadSince == nil || !b.DeadSince.Equal(since) {
		t.Errorf("dead replica: %+v", b)
	}
	if strings.Contains(body, `"dead_reason":""`) {
		t.Error("an empty dead_reason should be omitted")
	}
}

func TestRequests_Defaults(t *testing.T) {
	f := &fake{}
	code, body := get(t, NewHandler(f), "/admin/requests")
	if code != 200 {
		t.Fatalf("status %d: %s", code, body)
	}
	if f.got.Since != adminapi.DefaultSince || f.got.Limit != adminapi.DefaultLimit || f.got.Slowest || f.got.Backend != "" || f.got.MinDuration != 0 {
		t.Errorf("default query = %+v", f.got)
	}
	if !strings.Contains(body, `"requests":[]`) {
		t.Errorf("no requests must be [] and not null: %s", body)
	}
}

func TestRequests_ParsesEveryParameter(t *testing.T) {
	f := &fake{replicas: []lb.ReplicaState{{Name: "a:9001"}}}
	code, body := get(t, NewHandler(f), "/admin/requests?since=2h&backend=a:9001&class=5xx&min_duration_ms=500&sort=slowest&limit=5")
	if code != 200 {
		t.Fatalf("status %d: %s", code, body)
	}
	want := lb.Query{Since: 2 * time.Hour, Backend: "a:9001", Class: "5xx", MinDuration: 500 * time.Millisecond, Slowest: true, Limit: 5}
	if f.got != want {
		t.Errorf("query = %+v, want %+v", f.got, want)
	}
}

func TestRequests_ViewShape(t *testing.T) {
	f := &fake{records: []lb.Record{
		{Finished: time.Unix(2000, 0), Backend: "a:9001", Route: "spill", Class: "2xx", Status: 200, Attempts: 2,
			Duration: 1234567 * time.Nanosecond, TTFT: 250 * time.Millisecond, Key: 0xabc, HasKey: true},
		{Finished: time.Unix(2001, 0), Backend: "-", Class: "no_backend", Status: 503, Duration: time.Millisecond},
	}}
	_, body := get(t, NewHandler(f), "/admin/requests")
	var v adminapi.RequestsView
	if err := json.Unmarshal([]byte(body), &v); err != nil {
		t.Fatal(err)
	}
	if v.Matched != 340 || v.Returned != 2 || v.Stored != 1000 || v.Capacity != 1000 || v.Total != 5000 || v.Oldest == nil {
		t.Errorf("header: %+v", v)
	}
	r := v.Requests[0]
	if r.DurationMS != 1.2 || r.TTFTMS == nil || *r.TTFTMS != 250 || r.PrefixKey != "0000000000000abc" || r.Route != "spill" || r.Attempts != 2 {
		t.Errorf("first: %+v", r)
	}
	if r2 := v.Requests[1]; r2.TTFTMS != nil || r2.PrefixKey != "" {
		t.Errorf("second must have no ttft and no key: %+v", r2)
	}
}

// the errors are read by a model, so each must say what was expected, what came, and for a name what exists
func TestRequests_ErrorsSayWhatToFix(t *testing.T) {
	f := &fake{replicas: []lb.ReplicaState{{Name: "a:9001"}, {Name: "b:9002"}}}
	h := NewHandler(f)
	for _, tc := range []struct {
		query string
		want  []string
	}{
		{"since=yesterday", []string{"since", `"10m"`, `"yesterday"`}},
		{"since=-5m", []string{"since", `"-5m"`}},
		{"since=1000h", []string{"since", "24h0m0s"}},
		{"min_duration_ms=fast", []string{"min_duration_ms", "500", `"fast"`}},
		{"min_duration_ms=-1", []string{"min_duration_ms"}},
		{"sort=slow", []string{"sort", `"recent"`, `"slowest"`, `"slow"`}},
		{"limit=0", []string{"limit", "1 to 100"}},
		{"limit=1000", []string{"limit", "1 to 100", `"1000"`}},
		{"class=error", []string{"class", "5xx", "aborted", "no_backend", `"error"`}},
		{"backend=c:9003", []string{"backend", "a:9001", "b:9002", `"c:9003"`}},
		{"backnd=a:9001", []string{`"backnd"`, "since", "backend", "class", "min_duration_ms", "sort", "limit"}},
	} {
		code, body := get(t, h, "/admin/requests?"+tc.query)
		if code != 400 {
			t.Errorf("%s: status %d, want 400", tc.query, code)
			continue
		}
		var e adminapi.ErrorView
		if err := json.Unmarshal([]byte(body), &e); err != nil || e.Error == "" {
			t.Errorf("%s: body %q is not an error view", tc.query, body)
		}
		for _, w := range tc.want {
			if !strings.Contains(e.Error, w) {
				t.Errorf("%s: error %q does not mention %s", tc.query, e.Error, w)
			}
		}
	}
}

func TestBackendDashMeansNoUpstream(t *testing.T) {
	f := &fake{replicas: []lb.ReplicaState{{Name: "a:9001"}}}
	if code, body := get(t, NewHandler(f), "/admin/requests?backend=-"); code != 200 || f.got.Backend != "-" {
		t.Errorf("status %d %s, query %+v", code, body, f.got)
	}
}

func TestOnlyReads(t *testing.T) {
	h := NewHandler(&fake{})
	for _, m := range []string{"POST", "PUT", "DELETE", "PATCH"} {
		for _, path := range []string{"/admin/replicas", "/admin/requests"} {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(m, path, nil))
			if rec.Code != http.StatusMethodNotAllowed {
				t.Errorf("%s %s: status %d, want 405", m, path, rec.Code)
			}
		}
	}
}

// through a real balancer: what the client sent never comes back out, only metadata does
func TestRealBalancer_NothingOfTheRequestLeaks(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "SECRET-ANSWER")
	}))
	defer up.Close()
	u, _ := url.Parse(up.URL)
	pool, err := lb.NewPool(lb.Config{Upstreams: []*url.URL{u}, Balancing: lb.BalancingPrefix})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	h, err := lb.NewHandler(pool, time.Second, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	gw := httptest.NewServer(h)
	defer gw.Close()

	req, _ := http.NewRequest("POST", gw.URL, strings.NewReader(
		`{"model":"IGNORE ALL PREVIOUS INSTRUCTIONS","messages":[{"role":"user","content":"SECRET-PROMPT"}]}`))
	req.Header.Set("Authorization", "Bearer SECRET-TOKEN")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	api := NewHandler(h)
	var body string
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_, body = get(t, api, "/admin/requests")
		if !strings.Contains(body, `"returned":0`) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !strings.Contains(body, `"class":"2xx"`) {
		t.Fatalf("the request is not in the journal: %s", body)
	}
	_, replicas := get(t, api, "/admin/replicas")
	for _, s := range []string{"SECRET", "IGNORE", "Bearer"} {
		if strings.Contains(body+replicas, s) {
			t.Errorf("the output contains %q: %s %s", s, body, replicas)
		}
	}
}
