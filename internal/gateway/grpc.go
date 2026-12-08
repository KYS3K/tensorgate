package gateway

import (
	"context"
	"crypto/rand"
	"fmt"
	"time"

	tgv1 "github.com/KYS3K/tensorgate/api/tensorgate/v1"
	"github.com/KYS3K/tensorgate/internal/metrics"
	"github.com/KYS3K/tensorgate/internal/toolcall"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// GRPCCompletions serves the Completions service of the protobuf contract with the same mock as the
// HTTP endpoint: the same X-Mock-* settings (as gRPC metadata, lowercase: x-mock-ttft), the same
// validation, the same metrics. See PROTOCOL.md.
//
// Differences from the HTTP stream, all on purpose:
//   - tokens are sent one by one every TPOT, with no coalescing: gRPC/HTTP2 does its own framing,
//     and there is no burst catch-up after a late wakeup;
//   - a stream that is cut (X-Mock-Cut-After) ends with the status UNAVAILABLE. The client's Recv
//     never returns io.EOF for it, and io.EOF is the only clean end of a gRPC stream.
//
// Cancel and deadline both arrive as the end of the stream context, and the handler stops at once.
// Both are counted as canceled: the server can't tell them apart for sure. When a deadline passes the client
// resets the stream itself, and that can reach the server before the server's own deadline timer fires,
// so the context ends with Canceled. The client sees the difference (its status is DEADLINE_EXCEEDED).
// The status the handler returns is mostly for the logs: after the reset nobody is there to read it.
type GRPCCompletions struct {
	tgv1.UnimplementedCompletionsServer
	h *CompletionsHandler
}

// NewGRPCCompletions serves h's mock settings and metrics over gRPC
func NewGRPCCompletions(h *CompletionsHandler) *GRPCCompletions {
	return &GRPCCompletions{h: h}
}

func (s *GRPCCompletions) StreamChat(req *tgv1.ChatRequest, stream grpc.ServerStreamingServer[tgv1.ChatEvent]) error {
	ctx := stream.Context()
	start := time.Now()

	model := req.GetModel()
	if model == "" {
		model = defaultModel
	}
	// each early return below is a rejected request
	outcome := metrics.OutcomeInvalidRequest
	defer func() {
		s.h.metrics.RequestDone(modelLabel(model), true, outcome)
	}()

	msgs := req.GetMessages()
	if ferr := validateMessages(len(msgs), func(i int) string { return msgs[i].GetRole() }); ferr != nil {
		return status.Error(codes.InvalidArgument, ferr.Error())
	}

	get := metadataGetter(ctx)
	cfg, err := s.h.resolveConfigFrom(get)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	tool, err := resolveToolMockFrom(get, true)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}

	s.h.metrics.StreamStarted()
	defer s.h.metrics.StreamEnded()

	// what ends the stream early, and what to tell the client and the metrics about it
	ended := func(err error) error {
		if ctx.Err() == nil {
			outcome = metrics.OutcomeWriteError
			return err
		}
		outcome = metrics.OutcomeCanceled
		return status.FromContextError(ctx.Err()).Err()
	}

	id := "chatcmpl-" + rand.Text()
	if !sleepCtx(ctx, cfg.TTFT) {
		return ended(ctx.Err())
	}
	for _, ev := range []*tgv1.ChatEvent{
		{Event: &tgv1.ChatEvent_Start{Start: &tgv1.Start{Id: id, Model: model, Created: start.Unix()}}},
		deltaEvent(&tgv1.Delta{Kind: &tgv1.Delta_Role{Role: "assistant"}}),
	} {
		if err := stream.Send(ev); err != nil {
			return ended(err)
		}
	}

	// the items of the stream: text tokens, or the fragments of tool calls
	var frags []toolcall.Fragment
	n, reason := cfg.Tokens, tgv1.FinishReason_FINISH_REASON_STOP
	if tool.Calls > 0 {
		frags = MockToolFragments(tool.Calls)
		n, reason = len(frags), tgv1.FinishReason_FINISH_REASON_TOOL_CALLS
	}

	var last time.Time
	for i := 0; i < n; i++ {
		if i > 0 && !sleepCtx(ctx, cfg.TPOT) {
			return ended(ctx.Err())
		}
		var d *tgv1.Delta
		if frags == nil {
			d = &tgv1.Delta{Kind: &tgv1.Delta_Content{Content: mockToken(i + 1)}}
		} else {
			f := frags[i]
			d = &tgv1.Delta{Kind: &tgv1.Delta_ToolCall{ToolCall: &tgv1.ToolCallDelta{
				Index: int32(f.Index), Id: f.ID, Name: f.Name, Arguments: f.Arguments,
			}}}
		}
		if err := stream.Send(deltaEvent(d)); err != nil {
			return ended(err)
		}

		now := time.Now()
		if i == 0 {
			s.h.metrics.ObserveTTFT(now.Sub(start))
		} else {
			s.h.metrics.ObserveTPOT(now.Sub(last))
		}
		last = now

		if tool.CutAfter > 0 && i+1 == tool.CutAfter {
			outcome = metrics.OutcomeAborted
			return status.Error(codes.Unavailable, fmt.Sprintf("mock backend cut the stream after %d fragments", tool.CutAfter))
		}
	}

	if err := stream.Send(&tgv1.ChatEvent{Event: &tgv1.ChatEvent_Finish{Finish: &tgv1.Finish{Reason: reason}}}); err != nil {
		return ended(err)
	}
	outcome = metrics.OutcomeCompleted
	return nil
}

// metadataGetter reads the mock settings from the call metadata; md.Get lowercases the key itself
func metadataGetter(ctx context.Context) func(string) string {
	md, _ := metadata.FromIncomingContext(ctx)
	return func(name string) string {
		if v := md.Get(name); len(v) > 0 {
			return v[0]
		}
		return ""
	}
}
