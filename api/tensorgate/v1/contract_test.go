package tensorgatev1

import (
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// These tests check the contract (api/tensorgate/v1/*.proto) through the Go code generated from it:
//
//	make proto
//
// They don't care which field numbers you picked, only that the contract has the shape the gateway
// relies on and keeps the promises that make a protobuf contract safe to change later.

func marshal(t *testing.T, m proto.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	return b
}

func roundTrip[M proto.Message](t *testing.T, in M, out M) {
	t.Helper()
	if err := proto.Unmarshal(marshal(t, in), out); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if !proto.Equal(in, out) {
		t.Fatalf("round trip changed the message:\n in: %v\nout: %v", in, out)
	}
}

func TestRoundTrip(t *testing.T) {
	t.Run("request", func(t *testing.T) {
		roundTrip(t, &ChatRequest{
			Model: "llama-3",
			Messages: []*ChatMessage{
				{Role: "system", Content: "be brief"},
				{Role: "user", Content: "привет, как дела?"},
			},
		}, &ChatRequest{})
	})
	t.Run("start", func(t *testing.T) {
		roundTrip(t, &ChatEvent{Event: &ChatEvent_Start{Start: &Start{
			Id: "chatcmpl-1", Model: "llama-3", Created: 1764000000,
		}}}, &ChatEvent{})
	})
	t.Run("role", func(t *testing.T) {
		roundTrip(t, &ChatEvent{Event: &ChatEvent_Delta{Delta: &Delta{
			Kind: &Delta_Role{Role: "assistant"},
		}}}, &ChatEvent{})
	})
	t.Run("content", func(t *testing.T) {
		roundTrip(t, &ChatEvent{Event: &ChatEvent_Delta{Delta: &Delta{
			Kind: &Delta_Content{Content: "tok"},
		}}}, &ChatEvent{})
	})
	t.Run("tool call", func(t *testing.T) {
		roundTrip(t, &ChatEvent{Event: &ChatEvent_Delta{Delta: &Delta{
			Kind: &Delta_ToolCall{ToolCall: &ToolCallDelta{
				Index: 1, Id: "call_2", Name: "get_weather", Arguments: `{"ci`,
			}},
		}}}, &ChatEvent{})
	})
	t.Run("finish", func(t *testing.T) {
		roundTrip(t, &ChatEvent{Event: &ChatEvent_Finish{Finish: &Finish{
			Reason: FinishReason_FINISH_REASON_TOOL_CALLS,
			Usage:  &Usage{PromptTokens: 12, CompletionTokens: 34},
		}}}, &ChatEvent{})
	})
}

// An event is exactly one of start, delta, finish, and a delta is exactly one of role, content,
// tool call. That is what oneof is for: the type says which, no "is this field empty?" guessing.
func TestOneofHoldsOneVariant(t *testing.T) {
	var ev ChatEvent
	if err := proto.Unmarshal(marshal(t, &ChatEvent{Event: &ChatEvent_Delta{Delta: &Delta{
		Kind: &Delta_Content{Content: "x"},
	}}}), &ev); err != nil {
		t.Fatal(err)
	}
	if ev.GetStart() != nil || ev.GetFinish() != nil {
		t.Fatalf("a delta event also reads as start/finish: %v", &ev)
	}
	d := ev.GetDelta()
	if d == nil {
		t.Fatalf("no delta in %v", &ev)
	}
	if d.GetRole() != "" || d.GetToolCall() != nil {
		t.Fatalf("a content delta also reads as role/tool call: %v", d)
	}
	if _, ok := d.GetKind().(*Delta_Content); !ok {
		t.Fatalf("kind = %T, want *Delta_Content", d.GetKind())
	}
}

// In proto3 a plain string that is "" is not sent at all, so "" and "not set" look the same.
// A oneof variant is different: it remembers that it was set. The gateway relies on this to tell
// "an empty content token" from "this delta is not a content delta".
func TestOneofSetToEmptyStaysSet(t *testing.T) {
	in := &Delta{Kind: &Delta_Content{Content: ""}}
	b := marshal(t, in)
	if len(b) == 0 {
		t.Fatal("a content delta with empty text marshals to nothing: it can't be told from an empty Delta")
	}
	var out Delta
	if err := proto.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	if _, ok := out.GetKind().(*Delta_Content); !ok {
		t.Fatalf("kind = %T, want *Delta_Content", out.GetKind())
	}

	if b := marshal(t, &Delta{}); len(b) != 0 {
		t.Fatalf("an empty Delta marshals to %d bytes, want 0", len(b))
	}
}

// Tool call arguments come in pieces. Only the first piece has id and name; the rest carry the index
// and a fragment. Index 0 is the default value, so it is not sent, and must still read back as 0.
func TestToolCallFragments(t *testing.T) {
	first := &ToolCallDelta{Index: 0, Id: "call_1", Name: "get_weather", Arguments: ""}
	next := &ToolCallDelta{Index: 0, Arguments: `ty":"Kyiv"}`}

	var got ToolCallDelta
	if err := proto.Unmarshal(marshal(t, next), &got); err != nil {
		t.Fatal(err)
	}
	if got.GetIndex() != 0 || got.GetId() != "" || got.GetName() != "" || got.GetArguments() != `ty":"Kyiv"}` {
		t.Fatalf("got %v", &got)
	}

	roundTrip(t, first, &ToolCallDelta{})
}

// A finish without usage and a finish with usage of zero tokens are different things:
// a message field remembers that it was set, a number does not.
func TestFinishUsagePresence(t *testing.T) {
	var without, with Finish
	if err := proto.Unmarshal(marshal(t, &Finish{Reason: FinishReason_FINISH_REASON_STOP}), &without); err != nil {
		t.Fatal(err)
	}
	if without.GetUsage() != nil {
		t.Fatalf("usage appeared from nowhere: %v", without.GetUsage())
	}
	if err := proto.Unmarshal(marshal(t, &Finish{Reason: FinishReason_FINISH_REASON_STOP, Usage: &Usage{}}), &with); err != nil {
		t.Fatal(err)
	}
	if with.GetUsage() == nil {
		t.Fatal("usage that was set to zeros was lost")
	}
}

// A reader that doesn't know a field must skip it and carry on: this is how a new field is added
// without breaking old clients. It must also keep the bytes, so a proxy that forwards
// a message doesn't strip what it doesn't understand.
func TestUnknownFieldsAreSkippedAndKept(t *testing.T) {
	in := &ChatEvent{Event: &ChatEvent_Delta{Delta: &Delta{Kind: &Delta_Content{Content: "tok"}}}}
	b := marshal(t, in)

	// fields 900 and 901 do not exist in the contract: a message from the future
	b = protowire.AppendTag(b, 900, protowire.VarintType)
	b = protowire.AppendVarint(b, 42)
	b = protowire.AppendTag(b, 901, protowire.BytesType)
	b = protowire.AppendString(b, "from the future")

	var out ChatEvent
	if err := proto.Unmarshal(b, &out); err != nil {
		t.Fatalf("a message with unknown fields must still parse: %v", err)
	}
	if got := out.GetDelta().GetContent(); got != "tok" {
		t.Fatalf("content = %q, want %q", got, "tok")
	}
	if len(out.ProtoReflect().GetUnknown()) == 0 {
		t.Fatal("unknown fields were dropped")
	}
	again := marshal(t, &out)
	if string(again) != string(b) {
		t.Fatalf("forwarding changed the bytes:\n got: %x\nwant: %x", again, b)
	}
}

func TestEnumZeroIsUnspecified(t *testing.T) {
	if FinishReason_FINISH_REASON_UNSPECIFIED != 0 {
		t.Fatal("FINISH_REASON_UNSPECIFIED must be 0")
	}
	// a sender that forgot to set the reason must not look like a normal stop
	if got := (&Finish{}).GetReason(); got != FinishReason_FINISH_REASON_UNSPECIFIED {
		t.Fatalf("a Finish without a reason reads as %v", got)
	}
}

// Enums are open in proto3: a newer sender may use a value this reader has never heard of.
// It must parse, not fail.
func TestEnumUnknownValueParses(t *testing.T) {
	num := (&Finish{}).ProtoReflect().Descriptor().Fields().ByName("reason").Number()
	b := protowire.AppendTag(nil, num, protowire.VarintType)
	b = protowire.AppendVarint(b, 99)

	var f Finish
	if err := proto.Unmarshal(b, &f); err != nil {
		t.Fatalf("unknown enum value must parse: %v", err)
	}
	if f.GetReason() != FinishReason(99) {
		t.Fatalf("reason = %d, want 99", f.GetReason())
	}
	_ = f.GetReason().String() // must not panic
}

// Field numbers 1 to 15 take one byte for the tag, 16 to 2047 take two. A token event is sent
// thousands of times per stream, so the fields on its path should have the cheap numbers.
func TestHotFieldsHaveOneByteTags(t *testing.T) {
	for _, m := range []protoreflect.MessageDescriptor{
		(&ChatEvent{}).ProtoReflect().Descriptor(),
		(&Delta{}).ProtoReflect().Descriptor(),
		(&ToolCallDelta{}).ProtoReflect().Descriptor(),
	} {
		fields := m.Fields()
		for i := 0; i < fields.Len(); i++ {
			f := fields.Get(i)
			if f.Number() > 15 {
				t.Errorf("%s.%s = %d: a tag of this field takes two bytes", m.Name(), f.Name(), f.Number())
			}
		}
	}
}

// With the right numbers a content token is small: the outer tag and length of the event,
// then the tag and length of the delta... and the text itself.
func TestContentEventIsCompact(t *testing.T) {
	ev := &ChatEvent{Event: &ChatEvent_Delta{Delta: &Delta{Kind: &Delta_Content{Content: "tok"}}}}
	// 7 = tag+length of the delta (2) + tag+length of the content (2) + 3 bytes of text
	if n := proto.Size(ev); n > 7 {
		t.Fatalf("a 3-byte token takes %d bytes on the wire, want at most 7", n)
	}
}

func TestServiceShape(t *testing.T) {
	d, err := protoregistry.GlobalFiles.FindDescriptorByName("tensorgate.v1.Completions")
	if err != nil {
		t.Fatalf("service tensorgate.v1.Completions not found: %v", err)
	}
	svc, ok := d.(protoreflect.ServiceDescriptor)
	if !ok {
		t.Fatalf("tensorgate.v1.Completions is a %T, want a service", d)
	}
	m := svc.Methods().ByName("StreamChat")
	if m == nil {
		t.Fatal("rpc StreamChat not found")
	}
	if m.Input().Name() != "ChatRequest" || m.Output().Name() != "ChatEvent" {
		t.Fatalf("StreamChat(%s) returns %s, want StreamChat(ChatRequest) returns ChatEvent", m.Input().Name(), m.Output().Name())
	}
	if m.IsStreamingClient() || !m.IsStreamingServer() {
		t.Fatalf("StreamChat must be server-streaming: client=%v server=%v", m.IsStreamingClient(), m.IsStreamingServer())
	}
}
