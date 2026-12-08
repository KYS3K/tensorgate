package gateway

import (
	"fmt"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/KYS3K/tensorgate/internal/toolcall"
)

// ToolMock turns a streaming request into a tool calling stream: no text, only tool call fragments.
// It is set per request with headers, like MockConfig:
//
//	X-Mock-Tool-Calls: 2   the model calls 2 tools at once; their fragments come mixed (1..maxMockToolCalls)
//	X-Mock-Cut-After:  5   the stream is cut after 5 fragments, in the middle of the arguments:
//	                       no finish chunk, no [DONE], the connection is aborted
//
// X-Mock-TTFT and X-Mock-TPOT work as usual: TPOT is the pause between fragments.
// X-Mock-Tokens does not apply, the number of fragments comes from the calls.
type ToolMock struct {
	Calls    int // 0: an ordinary text stream
	CutAfter int // 0: the stream is not cut
}

const (
	maxMockToolCalls = 8
	maxMockCutAfter  = 1000
	// a piece of arguments is this many runes: small enough to split every call into several
	// fragments, and a rune is never cut in half, like a real model that sends whole tokens
	mockArgsPieceRunes = 4
)

func resolveToolMock(r *http.Request, stream bool) (ToolMock, error) {
	return resolveToolMockFrom(r.Header.Get, stream)
}

func resolveToolMockFrom(get func(string) string, stream bool) (ToolMock, error) {
	var tm ToolMock
	var err error
	if tm.Calls, err = intHeader(get, "X-Mock-Tool-Calls", 0, 0, maxMockToolCalls); err != nil {
		return ToolMock{}, err
	}
	if tm.CutAfter, err = intHeader(get, "X-Mock-Cut-After", 0, 0, maxMockCutAfter); err != nil {
		return ToolMock{}, err
	}
	if tm.Calls > 0 && !stream {
		return ToolMock{}, &HeaderError{"X-Mock-Tool-Calls", get("X-Mock-Tool-Calls"), "needs a streaming request"}
	}
	if tm.CutAfter > 0 && tm.Calls == 0 {
		return ToolMock{}, &HeaderError{"X-Mock-Cut-After", get("X-Mock-Cut-After"), "needs X-Mock-Tool-Calls"}
	}
	return tm, nil
}

var mockToolNames = []string{"get_weather", "get_time", "search_docs"}

// MockToolCall is the i-th call the mock makes (from 0): what a client must end up with after merging
// the fragments. The arguments are valid JSON with a non-ASCII text, quotes and "<", which are
// escaped twice on the way (inside the arguments and then inside the chunk), and every call has
// arguments of a different length, so the calls don't finish together.
func MockToolCall(i int) (id, name, args string) {
	id = fmt.Sprintf("call_%d", i+1)
	name = mockToolNames[i%len(mockToolNames)]
	args = fmt.Sprintf(`{"city":"Київ","note":"call %d says \"hi\" <b>%s","days":%d}`,
		i+1, strings.Repeat(" go", 3*i), i+3)
	return id, name, args
}

// MockToolFragments is the stream of n parallel calls as the mock sends it: first the opening
// fragment of every call (id and name, empty arguments), then pieces of the arguments taken
// from the calls in turn, so fragments of different calls alternate until the short ones run out.
func MockToolFragments(n int) []toolcall.Fragment {
	pieces := make([][]string, n)
	frags := make([]toolcall.Fragment, 0, n*8)
	for i := range n {
		id, name, args := MockToolCall(i)
		frags = append(frags, toolcall.Fragment{Index: i, ID: id, Name: name})
		pieces[i] = splitRunes(args, mockArgsPieceRunes)
	}
	for round := 0; ; round++ {
		added := false
		for i := range n {
			if round < len(pieces[i]) {
				frags = append(frags, toolcall.Fragment{Index: i, Arguments: pieces[i][round]})
				added = true
			}
		}
		if !added {
			return frags
		}
	}
}

func splitRunes(s string, n int) []string {
	var out []string
	for len(s) > 0 {
		end, runes := 0, 0
		for end < len(s) && runes < n {
			_, size := utf8.DecodeRuneInString(s[end:])
			end += size
			runes++
		}
		out = append(out, s[:end])
		s = s[end:]
	}
	return out
}
