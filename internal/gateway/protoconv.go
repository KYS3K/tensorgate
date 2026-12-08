package gateway

import (
	"errors"
	"fmt"
	"math"

	tgv1 "github.com/KYS3K/tensorgate/api/tensorgate/v1"
)

// This file converts between the two shapes of one stream: the OpenAI chunk JSON that the HTTP
// endpoint sends, and the events of the protobuf contract (api/tensorgate/v1/completions.proto).
//
// The two are written by hand next to each other and nothing generates one from the other, so the
// tests (protoconv_test.go) are what keeps them from drifting: a stream must survive the trip
// through both, and a field added to either side that this file doesn't handle fails a test.
//
// What does not cross over:
//   - choices other than choices[0], and the "object" field (always "chat.completion.chunk");
//   - finish reasons the contract has no value for, such as "content_filter": an error, not a guess;
//   - Finish.usage: the chunk structs of the gateway carry no usage.

const chunkObject = "chat.completion.chunk"

var (
	finishToProto = map[string]tgv1.FinishReason{
		"stop":       tgv1.FinishReason_FINISH_REASON_STOP,
		"length":     tgv1.FinishReason_FINISH_REASON_LENGTH,
		"tool_calls": tgv1.FinishReason_FINISH_REASON_TOOL_CALLS,
	}
	finishFromProto = map[tgv1.FinishReason]string{
		tgv1.FinishReason_FINISH_REASON_STOP:       "stop",
		tgv1.FinishReason_FINISH_REASON_LENGTH:     "length",
		tgv1.FinishReason_FINISH_REASON_TOOL_CALLS: "tool_calls",
	}
)

// ChunkToEvents converts the chunks of one stream, in order, into events.
// The first chunk also yields a Start: id, model and created are sent once, not in every chunk,
// so a later chunk that changes them is an error.
type ChunkToEvents struct {
	started bool
	id      string
	model   string
	created int64
}

// Events returns the events for one chunk, in the order a client must apply them: the start (first
// chunk only), then what the delta carries (role, text, tool call fragments), then the finish.
// The contract says a delta carries one thing, so a chunk that carries several becomes several events.
func (c *ChunkToEvents) Events(ch ChatCompletionChunk) ([]*tgv1.ChatEvent, error) {
	if len(ch.Choices) != 1 {
		return nil, fmt.Errorf("chunk has %d choices, the contract carries only choices[0]", len(ch.Choices))
	}
	choice := ch.Choices[0]
	if choice.Index != 0 {
		return nil, fmt.Errorf("chunk carries choices[%d], the contract carries only choices[0]", choice.Index)
	}

	var evs []*tgv1.ChatEvent
	if !c.started {
		c.started = true
		c.id, c.model, c.created = ch.ID, ch.Model, ch.Created
		evs = append(evs, &tgv1.ChatEvent{Event: &tgv1.ChatEvent_Start{Start: &tgv1.Start{
			Id: ch.ID, Model: ch.Model, Created: ch.Created,
		}}})
	} else if ch.ID != c.id || ch.Model != c.model || ch.Created != c.created {
		return nil, fmt.Errorf("chunk of %q/%q/%d in the stream of %q/%q/%d: the start is sent once",
			ch.ID, ch.Model, ch.Created, c.id, c.model, c.created)
	}

	d := choice.Delta
	if d.Role != "" {
		evs = append(evs, deltaEvent(&tgv1.Delta{Kind: &tgv1.Delta_Role{Role: d.Role}}))
	}
	if d.Content != "" {
		evs = append(evs, deltaEvent(&tgv1.Delta{Kind: &tgv1.Delta_Content{Content: d.Content}}))
	}
	for _, tc := range d.ToolCalls {
		if tc.Type != "" && tc.Type != "function" {
			return nil, fmt.Errorf("tool call type %q is not supported, only \"function\"", tc.Type)
		}
		if tc.Index < 0 || tc.Index > math.MaxInt32 {
			return nil, fmt.Errorf("tool call index %d does not fit the contract", tc.Index)
		}
		td := &tgv1.ToolCallDelta{Index: int32(tc.Index), Id: tc.ID}
		if tc.Function != nil {
			td.Name, td.Arguments = tc.Function.Name, tc.Function.Arguments
		}
		evs = append(evs, deltaEvent(&tgv1.Delta{Kind: &tgv1.Delta_ToolCall{ToolCall: td}}))
	}

	if choice.FinishReason != nil {
		reason, ok := finishToProto[*choice.FinishReason]
		if !ok {
			return nil, fmt.Errorf("finish_reason %q is not in the contract", *choice.FinishReason)
		}
		evs = append(evs, &tgv1.ChatEvent{Event: &tgv1.ChatEvent_Finish{Finish: &tgv1.Finish{Reason: reason}}})
	}
	return evs, nil
}

func deltaEvent(d *tgv1.Delta) *tgv1.ChatEvent {
	return &tgv1.ChatEvent{Event: &tgv1.ChatEvent_Delta{Delta: d}}
}

// EventsToChunk converts the events of one stream, in order, back into chunks.
type EventsToChunk struct {
	started bool
	id      string
	model   string
	created int64
}

// Chunk returns the chunk for one event, or nil for the Start, which only sets what every
// later chunk repeats.
func (c *EventsToChunk) Chunk(ev *tgv1.ChatEvent) (*ChatCompletionChunk, error) {
	if start := ev.GetStart(); start != nil {
		if c.started {
			return nil, errors.New("second start in one stream")
		}
		c.started = true
		c.id, c.model, c.created = start.GetId(), start.GetModel(), start.GetCreated()
		return nil, nil
	}
	if !c.started {
		return nil, errors.New("event before the start")
	}

	choice := ChunkChoice{Index: 0}
	switch e := ev.GetEvent().(type) {
	case *tgv1.ChatEvent_Delta:
		switch k := e.Delta.GetKind().(type) {
		case *tgv1.Delta_Role:
			choice.Delta.Role = k.Role
		case *tgv1.Delta_Content:
			choice.Delta.Content = k.Content
		case *tgv1.Delta_ToolCall:
			tc := k.ToolCall
			call := ChunkToolCall{
				Index:    int(tc.GetIndex()),
				ID:       tc.GetId(),
				Function: &ChunkFunction{Name: tc.GetName(), Arguments: tc.GetArguments()},
			}
			if call.ID != "" { // only the first fragment of a call says what it is
				call.Type = "function"
			}
			choice.Delta.ToolCalls = []ChunkToolCall{call}
		default:
			return nil, errors.New("delta carries nothing")
		}
	case *tgv1.ChatEvent_Finish:
		reason, ok := finishFromProto[e.Finish.GetReason()]
		if !ok {
			return nil, fmt.Errorf("finish reason %v has no OpenAI name", e.Finish.GetReason())
		}
		choice.FinishReason = &reason
	default:
		return nil, errors.New("event carries nothing")
	}

	return &ChatCompletionChunk{
		ID:      c.id,
		Object:  chunkObject,
		Created: c.created,
		Model:   c.model,
		Choices: []ChunkChoice{choice},
	}, nil
}
