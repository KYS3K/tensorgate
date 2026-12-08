package gateway

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	tgv1 "github.com/KYS3K/tensorgate/api/tensorgate/v1"
	"github.com/KYS3K/tensorgate/internal/sse"
	"google.golang.org/protobuf/proto"
)

// a real stream from the mock backend: the SSE body and the chunks in it
func mockStream(t testing.TB, tokens int, headers map[string]string) (body string, chunks []ChatCompletionChunk) {
	t.Helper()
	h := &CompletionsHandler{DefaultConfig: MockConfig{TPOT: time.Millisecond, Tokens: tokens}}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"stream":true,`+hiMessages+`}`))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	body = rec.Body.String()
	if err := sse.ReadEvents(strings.NewReader(body), func(_, data string) {
		if data == "[DONE]" {
			return
		}
		var ch ChatCompletionChunk
		if err := json.Unmarshal([]byte(data), &ch); err != nil {
			t.Fatalf("bad chunk %q: %v", data, err)
		}
		chunks = append(chunks, ch)
	}); err != nil {
		t.Fatal(err)
	}
	return body, chunks
}

// viaProtobuf sends the chunks of a stream through the contract: chunks -> events -> bytes -> events -> chunks
func viaProtobuf(t testing.TB, chunks []ChatCompletionChunk) (back []ChatCompletionChunk, wire [][]byte) {
	t.Helper()
	var to ChunkToEvents
	var from EventsToChunk
	for _, ch := range chunks {
		evs, err := to.Events(ch)
		if err != nil {
			t.Fatal(err)
		}
		for _, ev := range evs {
			b, err := proto.Marshal(ev)
			if err != nil {
				t.Fatal(err)
			}
			wire = append(wire, b)

			var got tgv1.ChatEvent
			if err := proto.Unmarshal(b, &got); err != nil {
				t.Fatal(err)
			}
			out, err := from.Chunk(&got)
			if err != nil {
				t.Fatal(err)
			}
			if out != nil {
				back = append(back, *out)
			}
		}
	}
	return back, wire
}

// Every kind of delta the gateway sends has to come out of the contract as it went in.
func TestProtoRoundTripOfRealStreams(t *testing.T) {
	for _, tt := range []struct {
		name    string
		tokens  int
		headers map[string]string
	}{
		{"text", 5, nil},
		{"one tool call", 3, map[string]string{"X-Mock-Tool-Calls": "1"}},
		{"parallel tool calls", 3, map[string]string{"X-Mock-Tool-Calls": "3"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, chunks := mockStream(t, tt.tokens, tt.headers)
			back, _ := viaProtobuf(t, chunks)
			if !reflect.DeepEqual(back, chunks) {
				t.Fatalf("the stream changed on the way:\n got %s\nwant %s", dump(back), dump(chunks))
			}
		})
	}
}

func dump(chunks []ChatCompletionChunk) string {
	b, _ := json.MarshalIndent(chunks, "", " ")
	return string(b)
}

func str(s string) *string { return &s }

// The contract says a delta carries one thing; JSON from other backends doesn't always.
func TestProtoSplitsAChunkThatCarriesSeveralThings(t *testing.T) {
	ch := ChatCompletionChunk{
		ID: "chatcmpl-1", Model: "m", Created: 5,
		Choices: []ChunkChoice{{
			Delta: ChunkDelta{
				Role:    "assistant",
				Content: "hi",
				ToolCalls: []ChunkToolCall{
					{Index: 0, ID: "call_a", Type: "function", Function: &ChunkFunction{Name: "f", Arguments: "{"}},
					{Index: 1, ID: "call_b", Type: "function", Function: &ChunkFunction{Name: "g", Arguments: "{"}},
				},
			},
			FinishReason: str("tool_calls"),
		}},
	}

	var to ChunkToEvents
	evs, err := to.Events(ch)
	if err != nil {
		t.Fatal(err)
	}

	var got []string
	for _, ev := range evs {
		switch e := ev.GetEvent().(type) {
		case *tgv1.ChatEvent_Start:
			got = append(got, "start")
		case *tgv1.ChatEvent_Delta:
			switch k := e.Delta.GetKind().(type) {
			case *tgv1.Delta_Role:
				got = append(got, "role")
			case *tgv1.Delta_Content:
				got = append(got, "content")
			case *tgv1.Delta_ToolCall:
				got = append(got, "call "+k.ToolCall.GetId())
			}
		case *tgv1.ChatEvent_Finish:
			got = append(got, "finish")
		}
	}
	want := []string{"start", "role", "content", "call call_a", "call call_b", "finish"}
	if !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}

	// the start goes out once per stream, not once per chunk
	next := ChatCompletionChunk{ID: ch.ID, Model: ch.Model, Created: ch.Created,
		Choices: []ChunkChoice{{Delta: ChunkDelta{Content: "x"}}}}
	evs, _ = to.Events(next)
	if len(evs) != 1 || evs[0].GetDelta() == nil {
		t.Fatalf("second chunk gave %v, want only a delta", evs)
	}

	// the Start carries them once, so a change would be lost on the way
	next.Model = "other"
	if evs, err := to.Events(next); err == nil {
		t.Fatalf("a chunk with another model gave %v, want an error", evs)
	}
}

// A chunk with nothing in it (an empty delta, no finish) has nothing to send.
func TestProtoEmptyChunkGivesNoEvents(t *testing.T) {
	var to ChunkToEvents
	_, _ = to.Events(ChatCompletionChunk{Choices: []ChunkChoice{{Delta: ChunkDelta{Role: "assistant"}}}})
	evs, err := to.Events(ChatCompletionChunk{Choices: []ChunkChoice{{}}})
	if err != nil || len(evs) != 0 {
		t.Fatalf("events=%v err=%v", evs, err)
	}
}

// What the contract can't carry must be an error: a silently changed stream is worse than a failed one.
func TestProtoRefusesWhatItCannotCarry(t *testing.T) {
	one := func(c ChunkChoice) ChatCompletionChunk { return ChatCompletionChunk{Choices: []ChunkChoice{c}} }

	for name, ch := range map[string]ChatCompletionChunk{
		"no choices":          {},
		"two choices":         {Choices: []ChunkChoice{{}, {Index: 1}}},
		"choice 1":            one(ChunkChoice{Index: 1}),
		"unknown finish":      one(ChunkChoice{FinishReason: str("content_filter")}),
		"unknown tool type":   one(ChunkChoice{Delta: ChunkDelta{ToolCalls: []ChunkToolCall{{Type: "custom"}}}}),
		"negative tool index": one(ChunkChoice{Delta: ChunkDelta{ToolCalls: []ChunkToolCall{{Index: -1}}}}),
		"huge tool index":     one(ChunkChoice{Delta: ChunkDelta{ToolCalls: []ChunkToolCall{{Index: 1 << 40}}}}),
	} {
		var to ChunkToEvents
		if evs, err := to.Events(ch); err == nil {
			t.Errorf("%s: no error, got %v", name, evs)
		}
	}
}

func TestProtoBadEventStreams(t *testing.T) {
	start := &tgv1.ChatEvent{Event: &tgv1.ChatEvent_Start{Start: &tgv1.Start{Id: "x"}}}
	content := &tgv1.ChatEvent{Event: &tgv1.ChatEvent_Delta{Delta: &tgv1.Delta{Kind: &tgv1.Delta_Content{Content: "x"}}}}

	for name, evs := range map[string][]*tgv1.ChatEvent{
		"delta before start":   {content},
		"second start":         {start, start},
		"empty event":          {start, {}},
		"empty delta":          {start, {Event: &tgv1.ChatEvent_Delta{Delta: &tgv1.Delta{}}}},
		"finish without a why": {start, {Event: &tgv1.ChatEvent_Finish{Finish: &tgv1.Finish{}}}},
		"unknown finish":       {start, {Event: &tgv1.ChatEvent_Finish{Finish: &tgv1.Finish{Reason: 99}}}},
	} {
		var from EventsToChunk
		var err error
		for _, ev := range evs {
			if _, err = from.Chunk(ev); err != nil {
				break
			}
		}
		if err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

// Drift guard. The Go chunk structs and the .proto are two descriptions of one stream, and nothing
// links them. If a field is added to either, this test fails until someone decides what it means
// on the other side: convert it in protoconv.go, or say here why it stays out.
func TestProtoConverterCoversEveryField(t *testing.T) {
	// json fields of the chunk structs
	handled := map[string]bool{
		"ChatCompletionChunk.id":      true, // Start.id
		"ChatCompletionChunk.created": true, // Start.created
		"ChatCompletionChunk.model":   true, // Start.model
		"ChatCompletionChunk.choices": true, // only choices[0]
		"ChunkChoice.index":           true, // must be 0
		"ChunkChoice.delta":           true,
		"ChunkChoice.finish_reason":   true, // Finish.reason
		"ChunkDelta.role":             true, // Delta.role
		"ChunkDelta.content":          true, // Delta.content
		"ChunkDelta.tool_calls":       true, // Delta.tool_call, one event per call
		"ChunkToolCall.index":         true,
		"ChunkToolCall.id":            true,
		"ChunkToolCall.type":          true, // always "function", set again on the way back by id
		"ChunkToolCall.function":      true,
		"ChunkFunction.name":          true,
		"ChunkFunction.arguments":     true,
	}
	excluded := map[string]string{
		"ChatCompletionChunk.object": "always chat.completion.chunk",
	}
	var found []string
	for _, v := range []any{ChatCompletionChunk{}, ChunkChoice{}, ChunkDelta{}, ChunkToolCall{}, ChunkFunction{}} {
		typ := reflect.TypeOf(v)
		for i := range typ.NumField() {
			name, _, _ := strings.Cut(typ.Field(i).Tag.Get("json"), ",")
			found = append(found, typ.Name()+"."+name)
		}
	}
	for _, f := range found {
		if !handled[f] && excluded[f] == "" {
			t.Errorf("%s is a new field of the chunk JSON: send it through the contract in protoconv.go, or exclude it here with a reason", f)
		}
	}
	for f := range handled {
		if !slices.Contains(found, f) {
			t.Errorf("%s is listed here but no longer exists in the chunk structs", f)
		}
	}

	// fields of the contract
	protoHandled := map[string]bool{
		"ChatEvent.start": true, "ChatEvent.delta": true, "ChatEvent.finish": true,
		"Start.id": true, "Start.model": true, "Start.created": true,
		"Delta.role": true, "Delta.content": true, "Delta.tool_call": true,
		"ToolCallDelta.index": true, "ToolCallDelta.id": true, "ToolCallDelta.name": true, "ToolCallDelta.arguments": true,
		"Finish.reason": true,
	}
	protoExcluded := map[string]string{
		"Finish.usage": "the chunk structs carry no usage; the gateway does not send it in streams",
	}
	var protoFound []string
	for _, m := range []proto.Message{&tgv1.ChatEvent{}, &tgv1.Start{}, &tgv1.Delta{}, &tgv1.ToolCallDelta{}, &tgv1.Finish{}} {
		md := m.ProtoReflect().Descriptor()
		for i := range md.Fields().Len() {
			protoFound = append(protoFound, string(md.Name())+"."+string(md.Fields().Get(i).Name()))
		}
	}
	for _, f := range protoFound {
		if !protoHandled[f] && protoExcluded[f] == "" {
			t.Errorf("%s is a new field of the .proto: convert it in protoconv.go, or exclude it here with a reason", f)
		}
	}
	for f := range protoHandled {
		if !slices.Contains(protoFound, f) {
			t.Errorf("%s is listed here but no longer exists in the .proto", f)
		}
	}
}

// What the contract is for: the same stream takes fewer bytes. The numbers are logged (go test -v)
// and quoted in PROTOCOL.md; the assertion only keeps the gain from quietly disappearing.
func TestProtoIsSmallerThanSSEJSON(t *testing.T) {
	for _, tt := range []struct {
		name    string
		tokens  int
		headers map[string]string
		// the share of the JSON size the protobuf stream must stay under
		atMost float64
	}{
		{"text, 200 tokens", 200, nil, 0.15},
		{"text, 20 tokens", 20, nil, 0.15},
		{"3 parallel tool calls", 3, map[string]string{"X-Mock-Tool-Calls": "3"}, 0.12},
	} {
		t.Run(tt.name, func(t *testing.T) {
			body, chunks := mockStream(t, tt.tokens, tt.headers)
			_, wire := viaProtobuf(t, chunks)

			// in gRPC every message gets a 5 byte prefix: a flag and the length
			const grpcPrefix = 5
			protoBytes := 0
			for _, b := range wire {
				protoBytes += len(b) + grpcPrefix
			}
			jsonBytes := len(body)
			gz := gzippedLikeAStream(t, body)
			ratio := float64(protoBytes) / float64(jsonBytes)
			t.Logf("SSE+JSON %d bytes (%d gzipped, flushed after every event), %d chunks; protobuf %d bytes in %d messages (with the 5 byte gRPC prefix); protobuf = %.1f%% of JSON, %.1f%% of gzipped JSON",
				jsonBytes, gz, len(chunks), protoBytes, len(wire), 100*ratio, 100*float64(protoBytes)/float64(gz))
			if ratio > tt.atMost {
				t.Errorf("protobuf is %.0f%% of the JSON size, want at most %.0f%%", 100*ratio, 100*tt.atMost)
			}
		})
	}
}

// gzippedLikeAStream is the size of the SSE body compressed the way a live stream has to be:
// flushed after every event, so each token is not held back waiting for more input.
// Without the flush gzip would look much better than it can be on a stream.
func gzippedLikeAStream(t testing.TB, body string) int {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	for _, ev := range strings.SplitAfter(body, "\n\n") {
		if _, err := zw.Write([]byte(ev)); err != nil {
			t.Fatal(err)
		}
		if err := zw.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Len()
}
