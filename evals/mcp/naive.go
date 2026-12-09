package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// The "before" toolset: what one writes first, three tools straight from the task list, one per question
// and named after the endpoint, with a one-line description, raw JSON as the answer, a hard-coded page of 20
// and an error that says nothing. It is a reconstruction (there was no real first draft to keep), meant to be
// what the usual first version looks like; every rule of tool design that the real server follows is broken here
// on purpose, so the eval can show what each one buys.

type naiveReplicas struct{}

type naiveRoutes struct {
	Since   string `json:"since,omitempty"`
	Backend string `json:"backend,omitempty"`
}

type naiveSlow struct {
	N int `json:"n,omitempty"`
}

func serveNaive(ctx context.Context, adminURL string) error {
	s := mcp.NewServer(&mcp.Implementation{Name: "tensorgate-naive", Version: "v0"}, nil)
	get := func(path string, q url.Values, only string) (*mcp.CallToolResult, any, error) {
		c := &http.Client{Timeout: 5 * time.Second}
		resp, err := c.Get(adminURL + path + "?" + q.Encode())
		if err != nil {
			return nil, nil, fmt.Errorf("request failed")
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			return nil, nil, fmt.Errorf("request failed") // "Invalid input"
		}
		if only != "" { // the page without its header: no matched, no stored, no word on what is missing
			var m map[string]json.RawMessage
			if json.Unmarshal(body, &m) == nil {
				body = m[only]
			}
		}
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(body)}}}, nil, nil
	}

	mcp.AddTool(s, &mcp.Tool{Name: "get_replicas", Description: "Get replicas."},
		func(_ context.Context, _ *mcp.CallToolRequest, _ naiveReplicas) (*mcp.CallToolResult, any, error) {
			return get("/admin/replicas", url.Values{}, "")
		})
	mcp.AddTool(s, &mcp.Tool{Name: "get_routes", Description: "Get routes."},
		func(_ context.Context, _ *mcp.CallToolRequest, in naiveRoutes) (*mcp.CallToolResult, any, error) {
			q := url.Values{"limit": {"20"}}
			if in.Since != "" {
				q.Set("since", in.Since)
			}
			if in.Backend != "" {
				q.Set("backend", in.Backend)
			}
			return get("/admin/requests", q, "requests")
		})
	mcp.AddTool(s, &mcp.Tool{Name: "get_slow", Description: "Get slow requests."},
		func(_ context.Context, _ *mcp.CallToolRequest, in naiveSlow) (*mcp.CallToolResult, any, error) {
			n := in.N
			if n <= 0 {
				n = 10
			}
			return get("/admin/requests", url.Values{"sort": {"slowest"}, "limit": {strconv.Itoa(n)}}, "requests")
		})
	return s.Run(ctx, &mcp.StdioTransport{})
}
