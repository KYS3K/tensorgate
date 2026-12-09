// Package mcptools is an MCP server that lets an AI agent look at a running Tensorgate gateway.
// It is read-only twice over: the gateway's admin API (internal/admin) has nothing that changes
// state, and this package reaches the gateway only through that API, with GET. It does not import
// the gateway code, only the JSON types in adminapi.
//
// The tools are written for a model, not for a person: they return a short text, not the raw JSON,
// say how far back their data reaches, and their errors say what to change.
package mcptools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/KYS3K/tensorgate/internal/admin/adminapi"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	ToolReplicas = "tensorgate_get_replicas"
	ToolRequests = "tensorgate_find_requests"

	maxBody = 1 << 20
)

// New builds the server. adminURL is where the gateway runs its admin API, e.g. http://127.0.0.1:6061.
func New(adminURL string, client *http.Client, version string) *mcp.Server {
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	g := &gateway{base: strings.TrimRight(adminURL, "/"), client: client}

	s := mcp.NewServer(&mcp.Implementation{Name: "tensorgate", Version: version}, &mcp.ServerOptions{
		Instructions: "Read-only view of a running Tensorgate LLM gateway: its replicas and its recently finished requests.",
	})
	readOnly := &mcp.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true, OpenWorldHint: new(false)}

	mcp.AddTool(s, &mcp.Tool{
		Name:  ToolReplicas,
		Title: "Tensorgate replicas",
		Description: "List every replica (upstream) behind the Tensorgate gateway with its state right now: " +
			"alive or out of rotation, how many streams it is serving at this moment (in_flight), and for a replica that is " +
			"out of rotation, why and since when. Use it first when requests fail or get slow, to see whether a replica was " +
			"taken out of rotation. It shows the present only, not history: to see what happened to recent requests use " +
			ToolRequests + ".",
		Annotations: readOnly,
	}, g.getReplicas)

	mcp.AddTool(s, &mcp.Tool{
		Name:  ToolRequests,
		Title: "Tensorgate recent requests",
		Description: "Find recently finished requests that went through the gateway's load balancer. Each row says which " +
			"replica answered (backend), how the router chose it (route), how many replicas were tried (attempts; more than 1 " +
			"means a retry after a failure), the HTTP status, the total duration and the time to first token (ttft). " +
			"Use sort=slowest to find slow requests, class=5xx or class=aborted to find failed ones, backend=<replica name> to look at " +
			"one replica (names come from " + ToolReplicas + "), min_duration_ms to keep only slow ones. " +
			"Meaning of route: home = the replica that owns the request's prompt prefix; spill = the owner was overloaded, down or " +
			"already tried, so the next replica on the ring took it; no_key = no prefix to route by, the least busy replica was " +
			"picked; fallback = nobody was under the load cap. " +
			"Only the last requests are kept (about a thousand): the answer states how far back it reaches, so read that " +
			"before you conclude that nothing happened. It holds metadata only, never prompts or answers.",
		Annotations: readOnly,
	}, g.findRequests)
	return s
}

type gateway struct {
	base   string
	client *http.Client
}

type noInput struct{}

type findInput struct {
	Since         string `json:"since,omitempty" jsonschema:"how far back to look, as a duration like 10m, 90s or 2h (from 1s to 24h). Default 10m"`
	Backend       string `json:"backend,omitempty" jsonschema:"only requests answered by this replica, by the name that tensorgate_get_replicas shows. The name - means requests that no replica answered"`
	Class         string `json:"class,omitempty" jsonschema:"only requests that ended this way: 2xx, 3xx, 4xx, 5xx (an error answer), aborted (a stream cut after it had started), canceled (the client left), no_backend (no replica could take it, 503). Use 5xx or aborted to find failures"`
	MinDurationMS int    `json:"min_duration_ms,omitempty" jsonschema:"only requests that took at least this many milliseconds, e.g. 500"`
	Sort          string `json:"sort,omitempty" jsonschema:"recent (newest first, the default) or slowest (longest first)"`
	Limit         int    `json:"limit,omitempty" jsonschema:"how many requests to return, from 1 to 100. Default 20"`
}

func (g *gateway) getReplicas(ctx context.Context, _ *mcp.CallToolRequest, _ noInput) (*mcp.CallToolResult, any, error) {
	var v adminapi.ReplicasView
	if err := g.get(ctx, "/admin/replicas", nil, &v); err != nil {
		return nil, nil, err
	}
	return text(renderReplicas(v)), nil, nil
}

func (g *gateway) findRequests(ctx context.Context, _ *mcp.CallToolRequest, in findInput) (*mcp.CallToolResult, any, error) {
	q := url.Values{}
	set := func(k, v string) {
		if v != "" {
			q.Set(k, v)
		}
	}
	set("since", in.Since)
	set("backend", in.Backend)
	set("class", in.Class)
	set("sort", in.Sort)
	if in.MinDurationMS != 0 {
		set("min_duration_ms", strconv.Itoa(in.MinDurationMS))
	}
	if in.Limit != 0 {
		set("limit", strconv.Itoa(in.Limit))
	}

	var v adminapi.RequestsView
	if err := g.get(ctx, "/admin/requests", q, &v); err != nil {
		return nil, nil, err
	}
	return text(renderRequests(v, in)), nil, nil
}

func text(s string) *mcp.CallToolResult {
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: s}}}
}

// get asks the admin API. The errors it returns are shown to the model as they are.
func (g *gateway) get(ctx context.Context, path string, q url.Values, out any) error {
	u := g.base + path
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return fmt.Errorf("the admin URL %q is not valid: %w", g.base, err)
	}
	resp, err := g.client.Do(req)
	if err != nil {
		return fmt.Errorf("cannot reach the gateway admin API at %s (%v). Is the gateway running with -admin-addr, "+
			"and does this server's -admin-url point to it? This is a problem with the setup, retrying will not help", g.base, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return fmt.Errorf("reading the answer of the gateway admin API: %w", err)
	}

	switch resp.StatusCode {
	case http.StatusOK:
		if err := json.Unmarshal(body, out); err != nil {
			return fmt.Errorf("the gateway admin API answered something that is not the expected JSON (%v): is -admin-url pointing at the admin API?", err)
		}
		return nil
	case http.StatusBadRequest:
		var e adminapi.ErrorView
		if json.Unmarshal(body, &e) == nil && e.Error != "" {
			return errors.New(e.Error)
		}
	}
	return fmt.Errorf("the gateway admin API answered %d: %s. Does -admin-url point at the admin API (tensorgate -admin-addr) "+
		"and not at the gateway's main port?", resp.StatusCode, clip(string(body), 200))
}

func clip(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}

// ---- rendering ----

func renderReplicas(v adminapi.ReplicasView) string {
	alive := 0
	for _, r := range v.Replicas {
		if r.Alive {
			alive++
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%d replicas, %d alive (gateway time %s)\n", len(v.Replicas), alive, clock(v.Now))
	tw := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "NAME\tSTATE\tIN_FLIGHT\tDETAILS")
	for _, r := range v.Replicas {
		state, details := "alive", ""
		switch {
		case !r.Alive:
			state = "DEAD"
			details = "out of rotation"
			if r.DeadSince != nil {
				details += " since " + clock(*r.DeadSince) + " (" + ago(v.Now, *r.DeadSince) + ")"
			}
			details += ": " + r.DeadReason
		case r.PassiveFails > 0:
			details = fmt.Sprintf("the last %d requests to it in a row failed", r.PassiveFails)
		}
		fmt.Fprintf(tw, "%s\t%s\t%d\t%s\n", r.Name, state, r.InFlight, details)
	}
	tw.Flush()
	return trimLines(b.String())
}

func renderRequests(v adminapi.RequestsView, in findInput) string {
	var b strings.Builder
	order := "newest first"
	if in.Sort == "slowest" {
		order = "slowest first"
	}
	switch {
	case v.Matched == 0:
		b.WriteString("No request matched.\n")
	case v.Returned < v.Matched:
		fmt.Fprintf(&b, "%d requests matched, showing %d (%s). To see others narrow it with backend=, min_duration_ms= or a shorter since=.\n",
			v.Matched, v.Returned, order)
	default:
		fmt.Fprintf(&b, "%d requests matched (%s).\n", v.Matched, order)
	}
	b.WriteString(coverage(v, in))

	if len(v.Requests) == 0 {
		return b.String()
	}
	tw := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "FINISHED\tBACKEND\tCLASS\tSTATUS\tATTEMPTS\tDURATION\tTTFT\tROUTE")
	for _, r := range v.Requests {
		ttft := "-"
		if r.TTFTMS != nil {
			ttft = dur(*r.TTFTMS)
		}
		route := r.Route
		if route == "" {
			route = "-"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%d\t%s\t%s\t%s\n",
			ago(v.Now, r.Finished), r.Backend, r.Class, r.Status, r.Attempts, dur(r.DurationMS), ttft, route)
	}
	tw.Flush()
	return trimLines(b.String())
}

// coverage tells how far back the answer reaches. Two limits cut it: the journal forgets what is older than its
// oldest record, and the since window (10m when not given) skips what is older than itself. Either one makes
// "nothing failed" a wrong conclusion, so both are stated.
func coverage(v adminapi.RequestsView, in findInput) string {
	if v.Oldest == nil {
		return fmt.Sprintf("The journal is empty: no request has finished since the gateway started (%d so far).\n", v.Total)
	}
	age := v.Now.Sub(*v.Oldest).Round(time.Second)
	since := adminapi.DefaultSince
	if in.Since != "" {
		if d, err := time.ParseDuration(in.Since); err == nil {
			since = d
		}
	}
	full := v.Stored >= v.Capacity

	var s string
	if full {
		s = fmt.Sprintf("The journal is full: it keeps the last %d of the %d requests finished since start, and reaches back %s. Anything older is gone.\n",
			v.Capacity, v.Total, age)
	} else {
		s = fmt.Sprintf("The journal holds every request since the gateway started (%d, the oldest is %s old).\n", v.Total, age)
	}
	switch {
	case since < age:
		s += fmt.Sprintf("This answer searched only the since=%s window, not the whole journal. ", since)
		if wider := age.Truncate(time.Minute) + time.Minute; wider <= adminapi.MaxSince {
			s += fmt.Sprintf("Pass since=%s to search all of it.\n", wider)
		} else {
			s += fmt.Sprintf("Requests older than %s cannot be searched.\n", adminapi.MaxSince)
		}
	case full:
		s += fmt.Sprintf("The since=%s window reaches further back than that, so this answer covers only the last %s.\n", since, age)
	default:
		s += "The since window covers all of it, so nothing is missing.\n"
	}
	return s
}

// trimLines drops the padding tabwriter leaves behind an empty last column: it costs tokens and says nothing
func trimLines(s string) string {
	lines := strings.Split(s, "\n")
	for i, l := range lines {
		lines[i] = strings.TrimRight(l, " ")
	}
	return strings.Join(lines, "\n")
}

func clock(t time.Time) string { return t.UTC().Format("15:04:05Z") }

func ago(now, t time.Time) string {
	d := now.Sub(t)
	if d < 0 {
		d = 0
	}
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds ago", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm%02ds ago", int(d.Minutes()), int(d.Seconds())%60)
	default:
		return fmt.Sprintf("%dh%02dm ago", int(d.Hours()), int(d.Minutes())%60)
	}
}

func dur(ms float64) string {
	if ms >= 1000 {
		return fmt.Sprintf("%.2fs", ms/1000)
	}
	return fmt.Sprintf("%.1fms", ms)
}
