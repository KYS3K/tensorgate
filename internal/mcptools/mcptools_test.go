package mcptools

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/KYS3K/tensorgate/internal/admin"
	"github.com/KYS3K/tensorgate/internal/lb"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// source is a gateway with fixed contents: the real admin API in front of it, so the tests
// also catch a change of the admin API that the tools do not follow
type source struct {
	replicas []lb.ReplicaState
	journal  *lb.Journal
}

func (s *source) Replicas() []lb.ReplicaState { return s.replicas }
func (s *source) Requests(q lb.Query) lb.Result {
	return s.journal.Query(q, time.Now())
}

func add(j *lb.Journal, backend string, age, d time.Duration, class string, status, attempts int) {
	j.Add(lb.Record{
		Finished: time.Now().Add(-age), Backend: backend, Route: "home", Class: class, Status: status,
		Attempts: attempts, Duration: d, TTFT: d / 4,
	})
}

type methodLog struct {
	mu sync.Mutex
	m  []string
}

func (l *methodLog) add(s string) { l.mu.Lock(); l.m = append(l.m, s); l.mu.Unlock() }

func start(t *testing.T, adminURL string) *mcp.ClientSession {
	t.Helper()
	ct, st := mcp.NewInMemoryTransports()
	ctx := context.Background()
	ss, err := New(adminURL, nil, "test").Connect(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ss.Close() })
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test"}, nil).Connect(ctx, ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cs.Close() })
	return cs
}

// gatewayWith serves the admin API over src and remembers the HTTP methods it was asked with
func gatewayWith(t *testing.T, src admin.Source) (*mcp.ClientSession, *methodLog) {
	t.Helper()
	log := &methodLog{}
	api := admin.NewHandler(src)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		log.add(r.Method)
		api.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return start(t, srv.URL), log
}

func call(t *testing.T, cs *mcp.ClientSession, tool string, args map[string]any) (string, bool) {
	t.Helper()
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Fatalf("%s: protocol error: %v", tool, err)
	}
	var sb strings.Builder
	for _, c := range res.Content {
		sb.WriteString(c.(*mcp.TextContent).Text)
	}
	return sb.String(), res.IsError
}

func mustContain(t *testing.T, got string, parts ...string) {
	t.Helper()
	for _, p := range parts {
		if !strings.Contains(got, p) {
			t.Errorf("the answer does not contain %q:\n%s", p, got)
		}
	}
}

func TestTools_TwoReadOnlyOnes(t *testing.T) {
	cs, _ := gatewayWith(t, &source{journal: lb.NewJournal(10)})
	res, err := cs.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Tools) != 2 {
		t.Fatalf("%d tools, want 2", len(res.Tools))
	}
	for _, tool := range res.Tools {
		if !strings.HasPrefix(tool.Name, "tensorgate_") {
			t.Errorf("%s: no namespace", tool.Name)
		}
		if a := tool.Annotations; a == nil || !a.ReadOnlyHint {
			t.Errorf("%s is not marked read-only", tool.Name)
		}
		if len(tool.Description) < 200 {
			t.Errorf("%s: description of %d bytes is too short to guide a model", tool.Name, len(tool.Description))
		}
	}
	// the parameters of the search must explain themselves: that is all a model sees of them
	var find *mcp.Tool
	for _, tool := range res.Tools {
		if tool.Name == ToolRequests {
			find = tool
		}
	}
	schema, _ := find.InputSchema.(map[string]any)
	props, _ := schema["properties"].(map[string]any)
	for _, p := range []string{"since", "backend", "class", "min_duration_ms", "sort", "limit"} {
		prop, ok := props[p].(map[string]any)
		if !ok || prop["description"] == nil || prop["description"] == "" {
			t.Errorf("parameter %s has no description: %v", p, props[p])
		}
	}
}

func TestGetReplicas(t *testing.T) {
	src := &source{
		journal: lb.NewJournal(10),
		replicas: []lb.ReplicaState{
			{Name: "a:9001", Alive: true, InFlight: 4},
			{Name: "b:9002", Alive: true, PassiveFails: 2},
			{Name: "c:9003", DeadReason: "3 requests in a row failed", DeadSince: time.Now().Add(-90 * time.Second)},
		},
	}
	cs, _ := gatewayWith(t, src)
	got, isErr := call(t, cs, ToolReplicas, nil)
	if isErr {
		t.Fatal(got)
	}
	mustContain(t, got, "3 replicas, 2 alive",
		"a:9001", "alive", "b:9002", "the last 2 requests to it in a row failed",
		"c:9003", "DEAD", "out of rotation since", "1m30s ago", "3 requests in a row failed")
	if strings.Contains(got, "{") {
		t.Errorf("raw JSON leaked into the answer:\n%s", got)
	}
}

func TestFindRequests_Slowest(t *testing.T) {
	j := lb.NewJournal(100)
	add(j, "a:9001", 5*time.Second, 40*time.Millisecond, "2xx", 200, 1)
	add(j, "b:9002", 4*time.Second, 870*time.Millisecond, "2xx", 200, 1)
	add(j, "b:9002", 3*time.Second, 2500*time.Millisecond, "5xx", 502, 2)
	cs, _ := gatewayWith(t, &source{journal: j, replicas: []lb.ReplicaState{{Name: "a:9001"}, {Name: "b:9002"}}})

	got, isErr := call(t, cs, ToolRequests, map[string]any{"sort": "slowest", "limit": 2})
	if isErr {
		t.Fatal(got)
	}
	mustContain(t, got, "3 requests matched, showing 2 (slowest first)", "narrow it with", "2.50s", "870.0ms", "5xx", "502", "home")
	if strings.Contains(got, "40.0ms") {
		t.Errorf("the third, fastest request is over the limit:\n%s", got)
	}
	if i, k := strings.Index(got, "2.50s"), strings.Index(got, "870.0ms"); i > k {
		t.Errorf("not slowest first:\n%s", got)
	}

	got, _ = call(t, cs, ToolRequests, map[string]any{"backend": "a:9001", "min_duration_ms": 10})
	mustContain(t, got, "1 requests matched", "a:9001", "40.0ms")
}

func TestFindRequests_SaysHowFarBackItReaches(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		cs, _ := gatewayWith(t, &source{journal: lb.NewJournal(5)})
		got, _ := call(t, cs, ToolRequests, nil)
		mustContain(t, got, "No request matched", "journal is empty")
	})
	t.Run("not full: nothing is missing", func(t *testing.T) {
		j := lb.NewJournal(5)
		add(j, "a:9001", time.Minute, time.Second, "2xx", 200, 1)
		cs, _ := gatewayWith(t, &source{journal: j})
		got, _ := call(t, cs, ToolRequests, map[string]any{"min_duration_ms": 5000})
		mustContain(t, got, "No request matched", "every request since the gateway started", "nothing is missing")
	})
	t.Run("not full, but older than the default window", func(t *testing.T) {
		j := lb.NewJournal(5)
		add(j, "a:9001", time.Hour, time.Second, "5xx", 502, 1)
		add(j, "a:9001", time.Minute, time.Second, "2xx", 200, 1)
		cs, _ := gatewayWith(t, &source{journal: j})
		got, _ := call(t, cs, ToolRequests, map[string]any{"class": "5xx"})
		mustContain(t, got, "No request matched", "searched only the since=10m0s window", "since=1h1m0s")
		if strings.Contains(got, "nothing is missing") {
			t.Errorf("a 5xx an hour ago is outside the window, the answer must not say nothing is missing:\n%s", got)
		}
	})
	t.Run("full, window longer than the journal", func(t *testing.T) {
		j := lb.NewJournal(3)
		for i := range 7 {
			add(j, "a:9001", time.Duration(7-i)*10*time.Second, time.Second, "2xx", 200, 1)
		}
		cs, _ := gatewayWith(t, &source{journal: j})
		got, _ := call(t, cs, ToolRequests, map[string]any{"since": "1h"})
		mustContain(t, got, "journal is full", "last 3 of the 7", "Anything older is gone", "since=1h0m0s window reaches further back")
	})
	t.Run("full, window inside the journal", func(t *testing.T) {
		j := lb.NewJournal(3)
		for i := range 7 { // the three kept ones are 11 to 12 minutes old, so the 10 minutes asked for are inside
			add(j, "a:9001", 11*time.Minute+time.Duration(7-i)*time.Second, time.Second, "2xx", 200, 1)
		}
		cs, _ := gatewayWith(t, &source{journal: j})
		got, _ := call(t, cs, ToolRequests, map[string]any{"since": "10m"})
		mustContain(t, got, "journal is full")
		if strings.Contains(got, "reaches further back") {
			t.Errorf("a window that fits inside the journal must not warn:\n%s", got)
		}
	})
}

// the error is what a model reads to fix its next call
func TestErrorsTellTheModelWhatToChange(t *testing.T) {
	cs, _ := gatewayWith(t, &source{journal: lb.NewJournal(5), replicas: []lb.ReplicaState{{Name: "a:9001"}}})
	for _, tc := range []struct {
		args map[string]any
		want []string
	}{
		{map[string]any{"since": "yesterday"}, []string{`"10m"`, `"yesterday"`}},
		{map[string]any{"backend": "zzz"}, []string{"a:9001", `"zzz"`}},
		{map[string]any{"sort": "fastest"}, []string{`"recent"`, `"slowest"`}},
		{map[string]any{"limit": 500}, []string{"1 to 100"}},
	} {
		got, isErr := call(t, cs, ToolRequests, tc.args)
		if !isErr {
			t.Errorf("%v: not marked as an error: %s", tc.args, got)
		}
		mustContain(t, got, tc.want...)
	}
}

func TestGatewayDown(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()
	cs := start(t, url)
	for _, tool := range []string{ToolReplicas, ToolRequests} {
		got, isErr := call(t, cs, tool, nil)
		if !isErr {
			t.Errorf("%s: not an error: %s", tool, got)
		}
		mustContain(t, got, "cannot reach the gateway admin API", "-admin-addr", "-admin-url")
	}
}

func TestWrongAddressIsNamedAsSuch(t *testing.T) {
	for name, h := range map[string]http.HandlerFunc{
		"not the admin API": func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("<html>hello</html>")) },
		"server error":      func(w http.ResponseWriter, r *http.Request) { http.Error(w, "boom", 500) },
	} {
		srv := httptest.NewServer(h)
		cs := start(t, srv.URL)
		got, isErr := call(t, cs, ToolReplicas, nil)
		srv.Close()
		if !isErr {
			t.Errorf("%s: not an error: %s", name, got)
		}
		if !strings.Contains(got, "not the expected JSON") && !strings.Contains(got, "answered 500: boom") {
			t.Errorf("%s: unhelpful: %s", name, got)
		}
	}
}

func TestOnlyEverReads(t *testing.T) {
	j := lb.NewJournal(5)
	add(j, "a:9001", time.Second, time.Second, "2xx", 200, 1)
	cs, log := gatewayWith(t, &source{journal: j, replicas: []lb.ReplicaState{{Name: "a:9001", Alive: true}}})
	call(t, cs, ToolReplicas, nil)
	call(t, cs, ToolRequests, map[string]any{"sort": "slowest"})
	call(t, cs, ToolRequests, map[string]any{"since": "bad"})
	log.mu.Lock()
	defer log.mu.Unlock()
	if len(log.m) != 3 {
		t.Fatalf("%d calls reached the gateway, want 3", len(log.m))
	}
	for _, m := range log.m {
		if m != http.MethodGet {
			t.Errorf("the server sent %s", m)
		}
	}
}

// every tool answer costs context, so the biggest one is measured
func TestTheBiggestAnswerIsSmall(t *testing.T) {
	j := lb.NewJournal(1000)
	for range 1000 {
		add(j, "backend-with-a-longish-name:9001", time.Second, 1234*time.Millisecond, "aborted", 200, 2)
	}
	cs, _ := gatewayWith(t, &source{journal: j})
	got, _ := call(t, cs, ToolRequests, map[string]any{"limit": 100})
	if len(got) > 12_000 {
		t.Errorf("100 rows take %d bytes, too much context for one answer", len(got))
	}
	t.Logf("100 rows = %d bytes", len(got))
}

func TestFindRequests_ByClass(t *testing.T) {
	j := lb.NewJournal(100)
	add(j, "a:9001", 3*time.Second, 40*time.Millisecond, "2xx", 200, 1)
	add(j, "a:9001", 2*time.Second, 90*time.Millisecond, "5xx", 502, 1)
	add(j, "a:9001", time.Second, 50*time.Millisecond, "aborted", 200, 1)
	cs, _ := gatewayWith(t, &source{journal: j, replicas: []lb.ReplicaState{{Name: "a:9001"}}})

	got, isErr := call(t, cs, ToolRequests, map[string]any{"class": "5xx"})
	if isErr {
		t.Fatal(got)
	}
	mustContain(t, got, "1 requests matched", "502")
	if strings.Contains(got, "aborted") || strings.Contains(got, "2xx") {
		t.Errorf("only the 5xx request was asked for:\n%s", got)
	}
	got, isErr = call(t, cs, ToolRequests, map[string]any{"class": "error"})
	if !isErr {
		t.Fatalf("an unknown class must be an error: %s", got)
	}
	mustContain(t, got, "5xx", "aborted", `"error"`)
}
