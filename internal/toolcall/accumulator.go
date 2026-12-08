// Package toolcall puts the fragments of streamed tool calls back together, the way a client
// of the OpenAI streaming API does. The gateway itself never merges anything: it forwards
// fragments as they come. This package is what the tests (and clients) use to check that
// nothing was lost or glued into the wrong call on the way.
package toolcall

import (
	"encoding/json"
	"slices"
	"strings"
)

// Fragment is one piece of a tool call as it arrives in the stream.
// Only the first fragment of a call has ID and Name; the rest have just Index and a piece of Arguments.
type Fragment struct {
	Index     int
	ID        string
	Name      string
	Arguments string
}

// Call is a tool call put together from the fragments seen so far.
// Complete means it has a name and its arguments are a valid JSON object. Empty arguments are not,
// so a call that was cut off before its first argument byte is not Complete. Neither is "12": it is
// valid JSON, but only the prefix of a number that may go on. Complete is not the end of the stream.
type Call struct {
	Index     int
	ID        string
	Name      string
	Arguments string
	Complete  bool
}

// Accumulator merges fragments by Index (not by ID: later fragments have none).
// It does not know when the stream ends, Calls only says what it has right now.
// It is not safe for concurrent use.
type Accumulator struct {
	calls map[int]*entry
}

type entry struct {
	id   string
	name string
	args strings.Builder
}

func New() *Accumulator {
	return &Accumulator{calls: make(map[int]*entry)}
}

// Add merges one fragment. ID and Name are taken once, the first non-empty value wins, because
// some servers repeat them in every fragment. Arguments are appended exactly as they are:
// a piece can end inside an escape sequence or be a single space, so nothing is trimmed.
func (a *Accumulator) Add(f Fragment) {
	e := a.calls[f.Index]
	if e == nil {
		e = &entry{}
		a.calls[f.Index] = e
	}
	if e.id == "" {
		e.id = f.ID
	}
	if e.name == "" {
		e.name = f.Name
	}
	e.args.WriteString(f.Arguments)
}

// Calls returns a snapshot of every call seen so far, ordered by Index. The accumulator stays open:
// more fragments can be added afterwards, and changing the result does not affect it.
func (a *Accumulator) Calls() []Call {
	indexes := make([]int, 0, len(a.calls))
	for i := range a.calls {
		indexes = append(indexes, i)
	}
	slices.Sort(indexes)

	out := make([]Call, 0, len(indexes))
	for _, i := range indexes {
		e := a.calls[i]
		args := e.args.String()
		out = append(out, Call{
			Index:     i,
			ID:        e.id,
			Name:      e.name,
			Arguments: args,
			Complete:  e.name != "" && isObject(args),
		})
	}
	return out
}

// isObject: tool call arguments are always a JSON object, and a valid scalar can still be a prefix
func isObject(s string) bool {
	s = strings.TrimLeft(s, " \t\r\n")
	return strings.HasPrefix(s, "{") && json.Valid([]byte(s))
}
