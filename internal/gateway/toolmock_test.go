package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/KYS3K/tensorgate/internal/metrics"
	"github.com/KYS3K/tensorgate/internal/sse"
	"github.com/KYS3K/tensorgate/internal/toolcall"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// marshalToolChunk is the reference for toolCall: the same chunk built from the structs and json.Marshal
func marshalToolChunk(t testing.TB, c completion, index int, id, name, args string) []byte {
	t.Helper()
	tc := ChunkToolCall{Index: index, ID: id, Function: &ChunkFunction{Name: name, Arguments: args}}
	if id != "" {
		tc.Type = "function"
	}
	return marshalChunk(t, c, ChunkDelta{ToolCalls: []ChunkToolCall{tc}}, nil)
}

func FuzzChunkEncoderToolCall(f *testing.F) {
	for _, s := range []string{
		"", `{"city":"Kyiv"}`, `{"q":"say \"hi\" <b>"}`, "привет", "emoji 🙂", "\x00\x1f\n\t",
		"line sep", "bad utf8 \xff\xfe", "truncated \xe2\x82",
	} {
		f.Add(s, "call_1", "get_weather", 0, int64(1_700_000_000))
		f.Add(s, "", "", 3, int64(1))
	}
	f.Fuzz(func(t *testing.T, args, id, name string, index int, created int64) {
		if index < 0 {
			index = -index
			if index < 0 { // -MinInt
				index = 0
			}
		}
		c := completion{id: "chatcmpl-x", model: defaultModel, start: time.Unix(created, 0)}
		enc := newChunkEncoder(c)
		checkSame(t, "tool call", enc.toolCall(index, id, name, []byte(args)), marshalToolChunk(t, c, index, id, name, args))
	})
}

// the first fragment of a call and a later one look different on the wire
func TestChunkEncoderToolCallShapes(t *testing.T) {
	c := completion{id: "chatcmpl-x", model: defaultModel, start: time.Unix(1, 0)}
	enc := newChunkEncoder(c)

	first := string(enc.toolCall(1, "call_2", "get_time", nil))
	for _, want := range []string{`"index":1`, `"id":"call_2"`, `"type":"function"`, `"name":"get_time"`, `"arguments":""`} {
		if !strings.Contains(first, want) {
			t.Errorf("first fragment has no %s: %s", want, first)
		}
	}

	later := string(enc.toolCall(0, "", "", []byte(`{"a"`)))
	for _, bad := range []string{`"index":0,"id"`, `"type"`, `"name"`} {
		if strings.Contains(later, bad) {
			t.Errorf("a later fragment has %s: %s", bad, later)
		}
	}
	// index 0 is a real value and must be written: a client merges by it
	if !strings.Contains(later, `"index":0`) {
		t.Errorf("a later fragment of call 0 has no index: %s", later)
	}
}

func TestMockToolCallsAreValid(t *testing.T) {
	for i := range maxMockToolCalls {
		id, name, args := MockToolCall(i)
		if id == "" || name == "" || !json.Valid([]byte(args)) {
			t.Errorf("call %d: id=%q name=%q args=%q", i, id, name, args)
		}
	}
	// different lengths, so the calls don't end together
	_, _, a0 := MockToolCall(0)
	_, _, a1 := MockToolCall(1)
	if len(a0) == len(a1) {
		t.Error("calls 0 and 1 have arguments of the same length")
	}
}

func TestMockToolFragments(t *testing.T) {
	const n = 3
	frags := MockToolFragments(n)

	// the first n are the openers, in index order, with no arguments
	for i := range n {
		id, name, _ := MockToolCall(i)
		if want := (toolcall.Fragment{Index: i, ID: id, Name: name}); frags[i] != want {
			t.Fatalf("fragment %d = %+v, want the opener %+v", i, frags[i], want)
		}
	}

	// the pieces of different calls alternate: this is what a client must be able to merge
	switches := 0
	for i := n + 1; i < len(frags); i++ {
		if frags[i].Index != frags[i-1].Index {
			switches++
		}
		if frags[i].ID != "" || frags[i].Name != "" {
			t.Errorf("fragment %d repeats id/name: %+v", i, frags[i])
		}
		if !utf8.ValidString(frags[i].Arguments) {
			t.Errorf("fragment %d splits a rune: %q", i, frags[i].Arguments)
		}
	}
	if switches < n {
		t.Errorf("the pieces switch between calls only %d times: not interleaved", switches)
	}

	// and they put every call back together exactly
	acc := toolcall.New()
	for _, f := range frags {
		acc.Add(f)
	}
	for i, got := range acc.Calls() {
		id, name, args := MockToolCall(i)
		want := toolcall.Call{Index: i, ID: id, Name: name, Arguments: args, Complete: true}
		if got != want {
			t.Errorf("call %d = %+v, want %+v", i, got, want)
		}
	}
}

func startToolMock(t *testing.T, cfg MockConfig) (*httptest.Server, *prometheus.Registry) {
	t.Helper()
	h, reg := meteredCompletions(cfg)
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv, reg
}

func postStream(t *testing.T, url string, headers map[string]string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(`{"stream":true,`+hiMessages+`}`))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

// toolStream is what a client got from a tool calling stream
type toolStream struct {
	events    []string            // data of every event, [DONE] included
	fragments []toolcall.Fragment // the tool call fragments in the order they came
	finish    string              // finish_reason of the last chunk, "" if there was none
	done      bool                // [DONE] arrived
	err       error               // why reading stopped, nil if the body ended cleanly
}

func readToolStream(t *testing.T, body io.Reader) toolStream {
	t.Helper()
	var s toolStream
	s.err = sse.ReadEvents(body, func(_, data string) {
		s.events = append(s.events, data)
		if data == "[DONE]" {
			s.done = true
			return
		}
		var ch ChatCompletionChunk
		if err := json.Unmarshal([]byte(data), &ch); err != nil {
			t.Errorf("bad chunk %q: %v", data, err)
			return
		}
		choice := ch.Choices[0]
		if choice.FinishReason != nil {
			s.finish = *choice.FinishReason
		}
		if choice.Delta.Content != "" {
			t.Errorf("a tool calling stream has text: %q", choice.Delta.Content)
		}
		for _, tc := range choice.Delta.ToolCalls {
			f := toolcall.Fragment{Index: tc.Index, ID: tc.ID}
			if tc.Function != nil {
				f.Name, f.Arguments = tc.Function.Name, tc.Function.Arguments
			}
			s.fragments = append(s.fragments, f)
		}
	})
	return s
}

func fastToolMock() MockConfig {
	return MockConfig{TTFT: 0, TPOT: time.Millisecond, Tokens: 3}
}

func TestToolStreamDeliversEveryFragment(t *testing.T) {
	for _, n := range []int{1, 2, 3, maxMockToolCalls} {
		srv, _ := startToolMock(t, fastToolMock())
		resp := postStream(t, srv.URL, map[string]string{"X-Mock-Tool-Calls": strconv.Itoa(n)})
		s := readToolStream(t, resp.Body)

		if s.err != nil {
			t.Fatalf("n=%d: %v", n, s.err)
		}
		if want := MockToolFragments(n); !reflect.DeepEqual(s.fragments, want) {
			t.Fatalf("n=%d: the client got other fragments than were sent:\n got %+v\nwant %+v", n, s.fragments, want)
		}
		if s.finish != "tool_calls" || !s.done {
			t.Errorf("n=%d: finish=%q done=%v, want tool_calls and [DONE]", n, s.finish, s.done)
		}
		// role + fragments + finish + [DONE]
		if want := 1 + len(s.fragments) + 1 + 1; len(s.events) != want {
			t.Errorf("n=%d: %d events, want %d", n, len(s.events), want)
		}
	}
}

// What the whole thing is for: merge by index what came and get the calls the model made.
func TestToolStreamMergesIntoTheCalls(t *testing.T) {
	const n = 3
	srv, _ := startToolMock(t, fastToolMock())
	s := readToolStream(t, postStream(t, srv.URL, map[string]string{"X-Mock-Tool-Calls": strconv.Itoa(n)}).Body)

	acc := toolcall.New()
	for _, f := range s.fragments {
		acc.Add(f)
	}
	calls := acc.Calls()
	if len(calls) != n {
		t.Fatalf("got %d calls, want %d", len(calls), n)
	}
	for i, c := range calls {
		id, name, args := MockToolCall(i)
		if want := (toolcall.Call{Index: i, ID: id, Name: name, Arguments: args, Complete: true}); c != want {
			t.Errorf("call %d = %+v, want %+v", i, c, want)
		}
	}
}

func TestToolStreamCutMidArguments(t *testing.T) {
	const n = 2
	total := len(MockToolFragments(n))

	for _, cut := range []int{1, n, n + 1, total / 2, total - 1, total} {
		srv, reg := startToolMock(t, fastToolMock())
		resp := postStream(t, srv.URL, map[string]string{"X-Mock-Tool-Calls": strconv.Itoa(n), "X-Mock-Cut-After": strconv.Itoa(cut)})
		s := readToolStream(t, resp.Body)

		// the client gets exactly the fragments before the cut, then a broken stream
		if want := MockToolFragments(n)[:cut]; !reflect.DeepEqual(s.fragments, want) {
			t.Errorf("cut=%d: fragments\n got %+v\nwant %+v", cut, s.fragments, want)
		}
		if s.err == nil || !errors.Is(s.err, io.ErrUnexpectedEOF) {
			t.Errorf("cut=%d: reading ended with %v, want an unexpected EOF: the stream must look broken, not finished", cut, s.err)
		}
		// the gateway doesn't invent an ending for the stream it cut
		if s.done || s.finish != "" {
			t.Errorf("cut=%d: finish=%q done=%v, want neither", cut, s.finish, s.done)
		}

		want := `
# HELP tensorgate_requests_total Completions requests by model, stream mode and outcome.
# TYPE tensorgate_requests_total counter
tensorgate_requests_total{model="tensorgate-mock-v0",outcome="aborted",stream="true"} 1
`
		waitMetric(t, reg, "tensorgate_requests_total", want)
	}
}

// waitMetric compares a metric with the expected text; the handler records its outcome a moment after
// the client sees the broken connection, so it is polled
func waitMetric(t *testing.T, reg *prometheus.Registry, name, want string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		err := testutil.GatherAndCompare(reg, strings.NewReader(want), name)
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A stream cut in the middle of the arguments leaves a call that is not Complete,
// and the call that was finished before the cut stays Complete.
func TestToolStreamCutLeavesAnIncompleteCall(t *testing.T) {
	const n = 2
	frags := MockToolFragments(n)

	// cut right before the last piece of the longest call
	cut := len(frags) - 1
	srv, _ := startToolMock(t, fastToolMock())
	s := readToolStream(t, postStream(t, srv.URL, map[string]string{
		"X-Mock-Tool-Calls": strconv.Itoa(n), "X-Mock-Cut-After": strconv.Itoa(cut),
	}).Body)

	acc := toolcall.New()
	for _, f := range s.fragments {
		acc.Add(f)
	}
	calls := acc.Calls()
	if len(calls) != n {
		t.Fatalf("got %d calls", len(calls))
	}
	if !calls[0].Complete {
		t.Errorf("call 0 ended before the cut, but is not complete: %+v", calls[0])
	}
	if calls[1].Complete {
		t.Errorf("call 1 was cut but looks complete: %+v", calls[1])
	}
}

// A cut point past the last fragment changes nothing: the stream ends normally.
func TestToolStreamCutPastTheEnd(t *testing.T) {
	const n = 2
	srv, _ := startToolMock(t, fastToolMock())
	s := readToolStream(t, postStream(t, srv.URL, map[string]string{
		"X-Mock-Tool-Calls": strconv.Itoa(n), "X-Mock-Cut-After": strconv.Itoa(len(MockToolFragments(n)) + 1),
	}).Body)
	if s.err != nil || !s.done || s.finish != "tool_calls" {
		t.Fatalf("err=%v done=%v finish=%q: the stream should have ended normally", s.err, s.done, s.finish)
	}
}

func TestToolStreamHeaderErrors(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		headers map[string]string
		param   string
	}{
		{"too many calls", `{"stream":true,` + hiMessages + `}`, map[string]string{"X-Mock-Tool-Calls": "9"}, "X-Mock-Tool-Calls"},
		{"negative calls", `{"stream":true,` + hiMessages + `}`, map[string]string{"X-Mock-Tool-Calls": "-1"}, "X-Mock-Tool-Calls"},
		{"not a number", `{"stream":true,` + hiMessages + `}`, map[string]string{"X-Mock-Tool-Calls": "two"}, "X-Mock-Tool-Calls"},
		{"calls without stream", `{` + hiMessages + `}`, map[string]string{"X-Mock-Tool-Calls": "1"}, "X-Mock-Tool-Calls"},
		{"cut without calls", `{"stream":true,` + hiMessages + `}`, map[string]string{"X-Mock-Cut-After": "3"}, "X-Mock-Cut-After"},
		{"negative cut", `{"stream":true,` + hiMessages + `}`, map[string]string{"X-Mock-Tool-Calls": "1", "X-Mock-Cut-After": "-1"}, "X-Mock-Cut-After"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(tt.body))
			for k, v := range tt.headers {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()
			testCompletions().ServeHTTP(rec, req)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", rec.Code)
			}
			var e ErrorResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil {
				t.Fatal(err)
			}
			if e.Error.Param == nil || *e.Error.Param != tt.param {
				t.Errorf("param = %v, want %q", e.Error.Param, tt.param)
			}
		})
	}
}

// 0 calls is the same as no header: an ordinary text stream
func TestToolCallsZeroIsATextStream(t *testing.T) {
	rec := post(t, testCompletions(), `{"stream":true,`+hiMessages+`}`)
	if !bytes.Contains(rec.Body.Bytes(), []byte(`"content"`)) {
		t.Fatal("no content in the default stream")
	}
	if bytes.Contains(rec.Body.Bytes(), []byte("tool_calls")) {
		t.Fatal("a stream without X-Mock-Tool-Calls has tool calls")
	}
}

// With no text in the stream, TTFT is the time to the first fragment, and every later fragment is a TPOT gap.
func TestToolStreamLatencyMetrics(t *testing.T) {
	t.Parallel()
	const (
		ttft = 30 * time.Millisecond
		tpot = 5 * time.Millisecond
		n    = 2
	)
	h, reg := meteredCompletions(MockConfig{TTFT: ttft, TPOT: tpot, Tokens: 3})
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"stream":true,`+hiMessages+`}`))
	req.Header.Set("X-Mock-Tool-Calls", strconv.Itoa(n))
	h.ServeHTTP(httptest.NewRecorder(), req)

	got := gather(t, reg, "tensorgate_ttft_seconds").GetHistogram()
	if got.GetSampleCount() != 1 {
		t.Fatalf("ttft observed %d times, want 1: a stream without text must still have a TTFT", got.GetSampleCount())
	}
	if s := got.GetSampleSum(); s < ttft.Seconds() || s > 1 {
		t.Errorf("ttft = %vs, want about %v", s, ttft)
	}

	frags := len(MockToolFragments(n))
	if got := gather(t, reg, "tensorgate_tpot_seconds").GetHistogram(); got.GetSampleCount() != uint64(frags-1) {
		t.Errorf("tpot observed %d times, want %d (a gap between each pair of fragments)", got.GetSampleCount(), frags-1)
	}
}

func TestToolStreamOutcomes(t *testing.T) {
	tests := []struct {
		name     string
		headers  map[string]string
		canceled bool
		outcome  metrics.Outcome
	}{
		{"completed", map[string]string{"X-Mock-Tool-Calls": "2"}, false, metrics.OutcomeCompleted},
		{"client gone", map[string]string{"X-Mock-Tool-Calls": "2", "X-Mock-TTFT": "30s"}, true, metrics.OutcomeCanceled},
		{"client gone between fragments", map[string]string{"X-Mock-Tool-Calls": "2", "X-Mock-TPOT": "5s"}, false, metrics.OutcomeCanceled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			h, reg := meteredCompletions(fastToolMock())
			srv := httptest.NewServer(h)
			defer srv.Close()

			if tt.canceled {
				// the request reaches the handler with a context that is already done
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/", strings.NewReader(`{"stream":true,`+hiMessages+`}`))
				for k, v := range tt.headers {
					req.Header.Set(k, v)
				}
				h.ServeHTTP(httptest.NewRecorder(), req)
			} else {
				req, _ := http.NewRequest(http.MethodPost, srv.URL, strings.NewReader(`{"stream":true,`+hiMessages+`}`))
				for k, v := range tt.headers {
					req.Header.Set(k, v)
				}
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				if tt.outcome == metrics.OutcomeCanceled {
					// read the first chunks, then walk away in the middle of the stream
					buf := make([]byte, 1)
					_, _ = resp.Body.Read(buf)
					resp.Body.Close()
				} else {
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}
			}

			want := `
# HELP tensorgate_requests_total Completions requests by model, stream mode and outcome.
# TYPE tensorgate_requests_total counter
tensorgate_requests_total{model="tensorgate-mock-v0",outcome="` + string(tt.outcome) + `",stream="true"} 1
`
			waitMetric(t, reg, "tensorgate_requests_total", want)
		})
	}
}
