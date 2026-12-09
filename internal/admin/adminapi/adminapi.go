// Package adminapi is the JSON the admin API (internal/admin) speaks, and nothing else: no gateway code.
// A client (cmd/tensorgate-mcp) imports this package and not the gateway, so its only way to the
// gateway is the read-only HTTP API.
package adminapi

import "time"

const (
	DefaultSince = 10 * time.Minute
	MaxSince     = 24 * time.Hour
	DefaultLimit = 20
	MaxLimit     = 100
)

// ReplicaView and RequestView are the JSON the endpoints answer with. The MCP server decodes the same types.
type ReplicaView struct {
	Name         string     `json:"name"`
	URL          string     `json:"url"`
	Alive        bool       `json:"alive"`
	InFlight     int64      `json:"in_flight"`
	PassiveFails int32      `json:"passive_fails"`
	DeadReason   string     `json:"dead_reason,omitempty"`
	DeadSince    *time.Time `json:"dead_since,omitempty"`
}

type ReplicasView struct {
	Now      time.Time     `json:"now"` // the gateway clock
	Replicas []ReplicaView `json:"replicas"`
}

type RequestView struct {
	Finished   time.Time `json:"finished"`
	Backend    string    `json:"backend"` // "-" if no upstream was reached
	Route      string    `json:"route,omitempty"`
	Class      string    `json:"class"`
	Status     int       `json:"status"`
	Attempts   int       `json:"attempts"`
	DurationMS float64   `json:"duration_ms"`
	TTFTMS     *float64  `json:"ttft_ms,omitempty"`
	PrefixKey  string    `json:"prefix_key,omitempty"`
}

type RequestsView struct {
	Now      time.Time     `json:"now"`     // the gateway clock, so the reader needs no clock of its own
	Matched  int           `json:"matched"` // before limit
	Returned int           `json:"returned"`
	Stored   int           `json:"stored"`   // requests in the journal now
	Capacity int           `json:"capacity"` // the journal keeps this many at most
	Total    uint64        `json:"total"`    // requests finished since the gateway started
	Oldest   *time.Time    `json:"oldest,omitempty"`
	Requests []RequestView `json:"requests"`
}

type ErrorView struct {
	Error string `json:"error"`
}
