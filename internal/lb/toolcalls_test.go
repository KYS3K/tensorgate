package lb

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	mock "github.com/KYS3K/tensorgate/internal/gateway"
	"github.com/KYS3K/tensorgate/internal/sse"
	"github.com/KYS3K/tensorgate/internal/toolcall"
)

// These tests put the real mock backend (internal/gateway) behind the load balancer and look at a
// tool calling stream from the client's side: the LB doesn't parse SSE, so every fragment must come
// out as it went in, and a stream the backend cut must reach the client as a cut stream.

const toolRequest = `{"stream":true,"messages":[{"role":"user","content":"weather?"}]}`

// toolUpstream is the mock backend; hits counts the requests that reached it
func toolUpstream(t *testing.T) (up *httptest.Server, hits *atomic.Int64) {
	t.Helper()
	h := mock.NewCompletionsHandler(nil)
	h.DefaultConfig = mock.MockConfig{TPOT: time.Millisecond, Tokens: 3}

	hits = new(atomic.Int64)
	up = newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		h.ServeHTTP(w, r)
	})
	return up, hits
}

// clientView is what the client of the gateway saw of a tool calling stream
type clientView struct {
	fragments []toolcall.Fragment
	events    int
	finish    string
	done      bool
	err       error // why reading stopped, nil if the body ended cleanly
}

func readToolStream(t *testing.T, gwURL string, headers map[string]string) clientView {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, gwURL+"/v1/chat/completions", strings.NewReader(toolRequest))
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
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}

	var v clientView
	v.err = sse.ReadEvents(resp.Body, func(_, data string) {
		v.events++
		if data == "[DONE]" {
			v.done = true
			return
		}
		var ch mock.ChatCompletionChunk
		if err := json.Unmarshal([]byte(data), &ch); err != nil {
			t.Errorf("bad chunk %q: %v", data, err)
			return
		}
		if fr := ch.Choices[0].FinishReason; fr != nil {
			v.finish = *fr
		}
		for _, tc := range ch.Choices[0].Delta.ToolCalls {
			f := toolcall.Fragment{Index: tc.Index, ID: tc.ID}
			if tc.Function != nil {
				f.Name, f.Arguments = tc.Function.Name, tc.Function.Arguments
			}
			v.fragments = append(v.fragments, f)
		}
	})
	return v
}

func TestToolCalls_ThroughLBNothingIsLostOrMixed(t *testing.T) {
	for _, n := range []int{1, 3} {
		up, hits := toolUpstream(t)
		m := startMetered(t, Config{}, up)
		host := m.p.Backends()[0].URL.Host

		v := readToolStream(t, m.gw.URL, map[string]string{"X-Mock-Tool-Calls": strconv.Itoa(n)})

		if v.err != nil {
			t.Fatalf("n=%d: %v", n, v.err)
		}
		want := mock.MockToolFragments(n)
		if !reflect.DeepEqual(v.fragments, want) {
			t.Fatalf("n=%d: the client got other fragments than the backend sent:\n got %+v\nwant %+v", n, v.fragments, want)
		}
		if v.finish != "tool_calls" || !v.done {
			t.Errorf("n=%d: finish=%q done=%v", n, v.finish, v.done)
		}

		// and what the client builds from them is what the model called
		acc := toolcall.New()
		for _, f := range v.fragments {
			acc.Add(f)
		}
		for i, c := range acc.Calls() {
			id, name, args := mock.MockToolCall(i)
			if wantCall := (toolcall.Call{Index: i, ID: id, Name: name, Arguments: args, Complete: true}); c != wantCall {
				t.Errorf("n=%d call %d = %+v, want %+v", n, i, c, wantCall)
			}
		}

		if hits.Load() != 1 {
			t.Errorf("n=%d: the backend got %d requests, want 1", n, hits.Load())
		}
		m.waitValue(t, requests, map[string]string{"backend": host, "class": "2xx"}, 1)
	}
}

// The backend dies in the middle of the arguments of a call. The client must get what was sent
// before, and then see the stream break: no retry (the client already has bytes), no [DONE]
// and no finish_reason made up by the LB, and the LB counts it as aborted.
func TestToolCalls_CutMidArgumentsReachesTheClient(t *testing.T) {
	const n = 2
	frags := mock.MockToolFragments(n)
	cut := len(frags) - 3 // inside the arguments, not at a call border

	up, hits := toolUpstream(t)
	m := startMetered(t, Config{}, up)
	host := m.p.Backends()[0].URL.Host

	v := readToolStream(t, m.gw.URL, map[string]string{
		"X-Mock-Tool-Calls": strconv.Itoa(n),
		"X-Mock-Cut-After":  strconv.Itoa(cut),
	})

	if !reflect.DeepEqual(v.fragments, frags[:cut]) {
		t.Errorf("the client got\n %+v\nwant the first %d fragments:\n %+v", v.fragments, cut, frags[:cut])
	}
	if v.err == nil || !errors.Is(v.err, io.ErrUnexpectedEOF) {
		t.Errorf("reading ended with %v, want an unexpected EOF: a cut stream must not look finished", v.err)
	}
	if v.done || v.finish != "" {
		t.Errorf("finish=%q done=%v: nobody should have finished a stream that was cut", v.finish, v.done)
	}

	// what the client has is not a finished call: it is told apart by Complete, not guessed
	acc := toolcall.New()
	for _, f := range v.fragments {
		acc.Add(f)
	}
	var incomplete int
	for _, c := range acc.Calls() {
		if !c.Complete {
			incomplete++
		}
	}
	if incomplete == 0 {
		t.Error("every call looks complete after a cut in the middle of the arguments")
	}

	m.waitValue(t, requests, map[string]string{"backend": host, "class": "aborted"}, 1)
	if got := m.value(t, requests, map[string]string{"backend": host, "class": "2xx"}); got != 0 {
		t.Errorf("a cut stream is counted as 2xx %v times", got)
	}
	if hits.Load() != 1 {
		t.Errorf("the backend got %d requests, want 1: a stream that has started must not be retried", hits.Load())
	}
	// the first chunk did reach the client, so there is a TTFT
	if count, _ := m.ttft(t); count != 1 {
		t.Errorf("ttft observed %d times, want 1", count)
	}
}
