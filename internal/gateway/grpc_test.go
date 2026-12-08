package gateway

import (
	"context"
	"errors"
	"io"
	"net"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	tgv1 "github.com/KYS3K/tensorgate/api/tensorgate/v1"
	"github.com/KYS3K/tensorgate/internal/toolcall"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// startGRPC serves the mock over an in-memory connection: a real gRPC server and client, no port.
// goleak (TestMain) fails the package if a stream handler or a connection outlives its test.
func startGRPC(t *testing.T, cfg MockConfig) (tgv1.CompletionsClient, *prometheus.Registry) {
	t.Helper()
	h, reg := meteredCompletions(cfg)

	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	tgv1.RegisterCompletionsServer(srv, NewGRPCCompletions(h))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop) // runs after the connection is closed below

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return tgv1.NewCompletionsClient(conn), reg
}

func fastGRPCMock() MockConfig { return MockConfig{TTFT: 0, TPOT: time.Millisecond, Tokens: 3} }

func hiRequest() *tgv1.ChatRequest {
	return &tgv1.ChatRequest{Messages: []*tgv1.ChatMessage{{Role: "user", Content: "hi"}}}
}

// withMock puts X-Mock-* settings into the call metadata ("x-mock-ttft", "5s", ...)
func withMock(ctx context.Context, kv ...string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, kv...)
}

// recvAll reads a stream to its end. The error is nil only for io.EOF, the one clean end of a stream.
func recvAll(t *testing.T, c tgv1.CompletionsClient, ctx context.Context, req *tgv1.ChatRequest) ([]*tgv1.ChatEvent, error) {
	t.Helper()
	stream, err := c.StreamChat(ctx, req)
	if err != nil {
		return nil, err
	}
	var evs []*tgv1.ChatEvent
	for {
		ev, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return evs, nil
		}
		if err != nil {
			return evs, err
		}
		evs = append(evs, ev)
	}
}

func fragmentsOf(evs []*tgv1.ChatEvent) []toolcall.Fragment {
	var out []toolcall.Fragment
	for _, ev := range evs {
		if tc := ev.GetDelta().GetToolCall(); tc != nil {
			out = append(out, toolcall.Fragment{
				Index: int(tc.GetIndex()), ID: tc.GetId(), Name: tc.GetName(), Arguments: tc.GetArguments(),
			})
		}
	}
	return out
}

func TestGRPCTextStream(t *testing.T) {
	c, _ := startGRPC(t, fastGRPCMock())
	evs, err := recvAll(t, c, context.Background(), hiRequest())
	if err != nil {
		t.Fatal(err)
	}

	// start, role, 3 tokens, finish
	if len(evs) != 6 {
		t.Fatalf("got %d events, want 6: %v", len(evs), evs)
	}
	start := evs[0].GetStart()
	if start == nil || !strings.HasPrefix(start.GetId(), "chatcmpl-") || start.GetModel() != defaultModel {
		t.Errorf("start = %v", evs[0])
	}
	if evs[1].GetDelta().GetRole() != "assistant" {
		t.Errorf("second event = %v, want the role", evs[1])
	}
	var text string
	for _, ev := range evs[2:5] {
		text += ev.GetDelta().GetContent()
	}
	if text != " token_1 token_2 token_3" {
		t.Errorf("text = %q", text)
	}
	if f := evs[5].GetFinish(); f == nil || f.GetReason() != tgv1.FinishReason_FINISH_REASON_STOP {
		t.Errorf("last event = %v, want finish STOP", evs[5])
	}
}

// The point of the day: one gateway, two protocols, the same stream. Whatever a gRPC client reads,
// converted back, must be what an HTTP client reads (but for the id and the time of the request).
func TestGRPCAndHTTPStreamsAgree(t *testing.T) {
	for _, tt := range []struct {
		name  string
		calls string // "" is a text stream
	}{
		{"text", ""},
		{"parallel tool calls", "3"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var httpHeaders map[string]string
			var md []string
			if tt.calls != "" {
				httpHeaders = map[string]string{"X-Mock-Tool-Calls": tt.calls}
				md = []string{"x-mock-tool-calls", tt.calls}
			}
			_, viaHTTP := mockStream(t, 4, httpHeaders)

			c, _ := startGRPC(t, MockConfig{TPOT: time.Millisecond, Tokens: 4})
			ctx := context.Background()
			if md != nil {
				ctx = withMock(ctx, md...)
			}
			evs, err := recvAll(t, c, ctx, hiRequest())
			if err != nil {
				t.Fatal(err)
			}
			var viaGRPC []ChatCompletionChunk
			var from EventsToChunk
			for _, ev := range evs {
				ch, err := from.Chunk(ev)
				if err != nil {
					t.Fatal(err)
				}
				if ch != nil {
					viaGRPC = append(viaGRPC, *ch)
				}
			}

			// every stream has its own random id and the time of its request
			for _, s := range [][]ChatCompletionChunk{viaHTTP, viaGRPC} {
				for i := range s {
					s[i].ID, s[i].Created = "", 0
				}
			}
			if !reflect.DeepEqual(viaGRPC, viaHTTP) {
				t.Fatalf("the protocols disagree:\n gRPC %s\n HTTP %s", dump(viaGRPC), dump(viaHTTP))
			}
		})
	}
}

func TestGRPCToolStreamMerges(t *testing.T) {
	const n = 3
	c, _ := startGRPC(t, fastGRPCMock())
	evs, err := recvAll(t, c, withMock(context.Background(), "x-mock-tool-calls", strconv.Itoa(n)), hiRequest())
	if err != nil {
		t.Fatal(err)
	}

	frags := fragmentsOf(evs)
	if want := MockToolFragments(n); !reflect.DeepEqual(frags, want) {
		t.Fatalf("fragments differ from what the mock makes:\n got %+v\nwant %+v", frags, want)
	}
	if f := evs[len(evs)-1].GetFinish(); f == nil || f.GetReason() != tgv1.FinishReason_FINISH_REASON_TOOL_CALLS {
		t.Errorf("last event = %v, want finish TOOL_CALLS", evs[len(evs)-1])
	}

	acc := toolcall.New()
	for _, f := range frags {
		acc.Add(f)
	}
	for i, got := range acc.Calls() {
		id, name, args := MockToolCall(i)
		if want := (toolcall.Call{Index: i, ID: id, Name: name, Arguments: args, Complete: true}); got != want {
			t.Errorf("call %d = %+v, want %+v", i, got, want)
		}
	}
}

// A cut gRPC stream must not look like a finished one: Recv returns a status, never io.EOF.
func TestGRPCCutIsAnErrorNotEOF(t *testing.T) {
	const n, cut = 2, 5
	c, reg := startGRPC(t, fastGRPCMock())
	evs, err := recvAll(t, c, withMock(context.Background(),
		"x-mock-tool-calls", strconv.Itoa(n), "x-mock-cut-after", strconv.Itoa(cut)), hiRequest())

	if status.Code(err) != codes.Unavailable {
		t.Fatalf("stream ended with %v, want UNAVAILABLE: a cut stream must not end like a finished one", err)
	}
	if got, want := fragmentsOf(evs), MockToolFragments(n)[:cut]; !reflect.DeepEqual(got, want) {
		t.Errorf("fragments before the cut:\n got %+v\nwant %+v", got, want)
	}
	for _, ev := range evs {
		if ev.GetFinish() != nil {
			t.Errorf("a finish was sent on a stream that was cut: %v", ev)
		}
	}
	waitMetric(t, reg, "tensorgate_requests_total", requestsWant("aborted"))
}

func requestsWant(outcome string) string {
	return `
# HELP tensorgate_requests_total Completions requests by model, stream mode and outcome.
# TYPE tensorgate_requests_total counter
tensorgate_requests_total{model="tensorgate-mock-v0",outcome="` + outcome + `",stream="true"} 1
`
}

// The client walks away in the middle of a stream: the handler has to stop at once, not at its next send.
// It sleeps 5s between tokens, so a handler that waits for the next send would need 5s to notice.
func TestGRPCClientCancelStopsTheHandler(t *testing.T) {
	c, reg := startGRPC(t, MockConfig{TTFT: 0, TPOT: 5 * time.Second, Tokens: 10})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := c.StreamChat(ctx, hiRequest())
	if err != nil {
		t.Fatal(err)
	}
	for range 3 { // start, role, the first token
		if _, err := stream.Recv(); err != nil {
			t.Fatal(err)
		}
	}

	began := time.Now()
	cancel()
	if _, err := stream.Recv(); status.Code(err) != codes.Canceled {
		t.Fatalf("Recv after cancel = %v, want CANCELED", err)
	}

	// the server learns about it and records it; far below the 5s of the pause it was in
	waitMetric(t, reg, "tensorgate_requests_total", requestsWant("canceled"))
	if d := time.Since(began); d > 2*time.Second {
		t.Errorf("the handler took %v to notice the cancel", d)
	}
}

// A deadline is the same thing for the handler (the context ends) but the client gets DEADLINE_EXCEEDED.
// The server counts it as canceled: see GRPCCompletions for why it can't be told from a cancel.
func TestGRPCDeadline(t *testing.T) {
	for _, tt := range []struct {
		name string
		cfg  MockConfig
		md   []string
	}{
		{"during the generation", MockConfig{TPOT: 30 * time.Millisecond, Tokens: 1000}, nil},
		{"before the first token", fastGRPCMock(), []string{"x-mock-ttft", "10s"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, reg := startGRPC(t, tt.cfg)
			ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
			defer cancel()
			if tt.md != nil {
				ctx = withMock(ctx, tt.md...)
			}

			began := time.Now()
			_, err := recvAll(t, c, ctx, hiRequest())
			if status.Code(err) != codes.DeadlineExceeded {
				t.Fatalf("stream ended with %v, want DEADLINE_EXCEEDED", err)
			}
			if d := time.Since(began); d > 2*time.Second {
				t.Errorf("took %v, the deadline was 150ms", d)
			}
			waitMetric(t, reg, "tensorgate_requests_total", requestsWant("canceled"))
		})
	}
}

func TestGRPCRejectsBadRequests(t *testing.T) {
	for _, tt := range []struct {
		name string
		req  *tgv1.ChatRequest
		md   []string
	}{
		{"no messages", &tgv1.ChatRequest{}, nil},
		{"message without a role", &tgv1.ChatRequest{Messages: []*tgv1.ChatMessage{{Content: "hi"}}}, nil},
		{"bad TPOT", hiRequest(), []string{"x-mock-tpot", "0"}},
		{"too many calls", hiRequest(), []string{"x-mock-tool-calls", "9"}},
		{"cut without calls", hiRequest(), []string{"x-mock-cut-after", "3"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, reg := startGRPC(t, fastGRPCMock())
			ctx := context.Background()
			if tt.md != nil {
				ctx = withMock(ctx, tt.md...)
			}
			evs, err := recvAll(t, c, ctx, tt.req)
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("got %v, want INVALID_ARGUMENT", err)
			}
			if len(evs) != 0 {
				t.Errorf("a rejected request got events: %v", evs)
			}
			waitMetric(t, reg, "tensorgate_requests_total", `
# HELP tensorgate_requests_total Completions requests by model, stream mode and outcome.
# TYPE tensorgate_requests_total counter
tensorgate_requests_total{model="tensorgate-mock-v0",outcome="invalid_request",stream="true"} 1
`)
		})
	}
}

// The metrics are the same ones the HTTP stream fills: TTFT on the first token, TPOT between tokens.
func TestGRPCLatencyMetrics(t *testing.T) {
	const ttft, tpot, tokens = 40 * time.Millisecond, 10 * time.Millisecond, 4
	c, reg := startGRPC(t, MockConfig{TTFT: ttft, TPOT: tpot, Tokens: tokens})
	if _, err := recvAll(t, c, context.Background(), hiRequest()); err != nil {
		t.Fatal(err)
	}
	waitMetric(t, reg, "tensorgate_requests_total", requestsWant("completed"))

	got := gather(t, reg, "tensorgate_ttft_seconds").GetHistogram()
	if got.GetSampleCount() != 1 || got.GetSampleSum() < ttft.Seconds() || got.GetSampleSum() > 1 {
		t.Errorf("ttft: count %d sum %vs, want 1 sample of about %v", got.GetSampleCount(), got.GetSampleSum(), ttft)
	}
	if got := gather(t, reg, "tensorgate_tpot_seconds").GetHistogram(); got.GetSampleCount() != tokens-1 {
		t.Errorf("tpot observed %d times, want %d", got.GetSampleCount(), tokens-1)
	}
}
