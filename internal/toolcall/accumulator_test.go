package toolcall

import (
	"reflect"
	"testing"
)

// The accumulator puts the pieces of tool calls that arrive in a stream back together.
//
// What you have to write (internal/toolcall/accumulator.go):
//
//	type Fragment struct {
//		Index     int
//		ID        string // only the first fragment of a call has it
//		Name      string // only the first fragment of a call has it
//		Arguments string // a piece of the arguments JSON, can be empty
//	}
//
//	type Call struct {
//		Index     int
//		ID        string
//		Name      string
//		Arguments string // all the pieces, in the order they came
//		Complete  bool   // see below
//	}
//
//	func New() *Accumulator
//	func (a *Accumulator) Add(f Fragment)
//	func (a *Accumulator) Calls() []Call // every call seen so far, ordered by Index
//
// A call is Complete when it has a name and its arguments are a valid JSON object.
// Empty arguments are not valid JSON, so they are not complete: a call that was cut off before
// its first argument byte must not be taken for a call without arguments.
// The accumulator does not know when the stream ends, it only says what it has right now.

// first and piece are shorthands: the first fragment of a call has an id and a name,
// the rest have only an index and a piece of the arguments.
func first(index int, id, name, args string) Fragment {
	return Fragment{Index: index, ID: id, Name: name, Arguments: args}
}

func piece(index int, args string) Fragment {
	return Fragment{Index: index, Arguments: args}
}

func accumulate(frags ...Fragment) []Call {
	a := New()
	for _, f := range frags {
		a.Add(f)
	}
	return a.Calls()
}

func TestNothingSeen(t *testing.T) {
	if got := New().Calls(); len(got) != 0 {
		t.Fatalf("a new accumulator has calls: %+v", got)
	}
}

func TestOneCallInPieces(t *testing.T) {
	got := accumulate(
		first(0, "call_1", "get_weather", ""), // the first fragment has no arguments yet
		piece(0, `{"ci`),
		piece(0, `ty":"Ky`),
		piece(0, `iv"}`),
	)
	want := []Call{{Index: 0, ID: "call_1", Name: "get_weather", Arguments: `{"city":"Kyiv"}`, Complete: true}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %+v\nwant %+v", got, want)
	}
}

// The trap: a later fragment has no id. If the accumulator looked calls up by id, every piece
// after the first would start a new call.
func TestMergesByIndexNotByID(t *testing.T) {
	got := accumulate(
		first(0, "call_1", "a", `{"x":`),
		piece(0, `1}`),
	)
	if len(got) != 1 {
		t.Fatalf("got %d calls, want 1: %+v", len(got), got)
	}
}

// Parallel calls: the model asks for two things at once and the pieces come mixed.
func TestInterleavedParallelCalls(t *testing.T) {
	got := accumulate(
		first(0, "call_a", "get_weather", ""),
		first(1, "call_b", "get_time", ""),
		piece(0, `{"city":`),
		piece(1, `{"tz":"UT`),
		piece(0, `"Kyiv"}`),
		piece(1, `C"}`),
	)
	want := []Call{
		{Index: 0, ID: "call_a", Name: "get_weather", Arguments: `{"city":"Kyiv"}`, Complete: true},
		{Index: 1, ID: "call_b", Name: "get_time", Arguments: `{"tz":"UTC"}`, Complete: true},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %+v\nwant %+v", got, want)
	}
}

// Calls come out ordered by index, whatever order they appeared in.
func TestCallsAreOrderedByIndex(t *testing.T) {
	got := accumulate(
		first(2, "c", "third", `{}`),
		first(0, "a", "first", `{}`),
		first(1, "b", "second", `{}`),
	)
	var names []string
	for _, c := range got {
		names = append(names, c.Name)
	}
	if want := []string{"first", "second", "third"}; !reflect.DeepEqual(names, want) {
		t.Fatalf("order = %v, want %v", names, want)
	}
}

// Indexes are not promised to be 0,1,2: a gap is not an error and must not create phantom calls.
func TestIndexGap(t *testing.T) {
	got := accumulate(
		first(0, "a", "f", `{}`),
		first(5, "b", "g", `{}`),
	)
	if len(got) != 2 || got[0].Index != 0 || got[1].Index != 5 {
		t.Fatalf("got %+v", got)
	}
}

// A call with no arguments: the model sends "{}" in one piece. This is a normal complete call.
func TestCallWithEmptyObjectArguments(t *testing.T) {
	got := accumulate(first(0, "call_1", "ping", `{}`))
	if len(got) != 1 || !got[0].Complete || got[0].Arguments != `{}` {
		t.Fatalf("got %+v", got)
	}
}

// The stream was cut: whatever is missing, the call must not look finished.
func TestCutOffCallsAreNotComplete(t *testing.T) {
	for _, tc := range []struct {
		name  string
		frags []Fragment
	}{
		{"in the middle of a string", []Fragment{first(0, "c", "f", `{"city":"Ky`)}},
		{"right after the opening brace", []Fragment{first(0, "c", "f", ``), piece(0, `{`)}},
		{"before any argument byte", []Fragment{first(0, "c", "f", ``)}},
		{"in the middle of a key", []Fragment{first(0, "c", "f", ``), piece(0, `{"ci`)}},
		{"a number that may go on", []Fragment{first(0, "c", "f", ``), piece(0, `12`)}},
		{"a valid scalar", []Fragment{first(0, "c", "f", `true`)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := accumulate(tc.frags...)
			if len(got) != 1 {
				t.Fatalf("got %d calls, want 1", len(got))
			}
			if got[0].Complete {
				t.Fatalf("a cut off call is Complete: %+v", got[0])
			}
		})
	}
}

// When a stream is cut with two calls going, the one that was finished stays finished
// and the other is marked incomplete: they don't affect each other.
func TestOneCompleteOneCut(t *testing.T) {
	got := accumulate(
		first(0, "a", "f", `{"x":1}`),
		first(1, "b", "g", `{"y":"cut`),
	)
	if len(got) != 2 || !got[0].Complete || got[1].Complete {
		t.Fatalf("got %+v", got)
	}
}

// The first fragment of a call never arrived (it was lost, or the stream was joined in the middle).
// The pieces are kept, but without a name the call is not complete.
func TestPiecesWithoutFirstFragment(t *testing.T) {
	got := accumulate(piece(0, `{"x":1}`))
	if len(got) != 1 {
		t.Fatalf("got %d calls, want 1", len(got))
	}
	if got[0].Name != "" || got[0].Arguments != `{"x":1}` {
		t.Fatalf("got %+v", got[0])
	}
	if got[0].Complete {
		t.Fatalf("a call without a name is Complete: %+v", got[0])
	}
}

// Some servers repeat id and name in every fragment. The name is taken once: it must not turn into
// "get_weatherget_weather", and the id must not be doubled either.
func TestRepeatedIDAndNameAreNotGlued(t *testing.T) {
	got := accumulate(
		first(0, "call_1", "get_weather", `{"a":`),
		first(0, "call_1", "get_weather", `1}`),
	)
	if len(got) != 1 {
		t.Fatalf("got %d calls, want 1", len(got))
	}
	if got[0].ID != "call_1" || got[0].Name != "get_weather" {
		t.Fatalf("id/name = %q/%q", got[0].ID, got[0].Name)
	}
	if got[0].Arguments != `{"a":1}` {
		t.Fatalf("arguments = %q", got[0].Arguments)
	}
}

// Arguments are glued byte for byte. A piece can end inside an escape sequence,
// and no piece is ever trimmed, even if it is only a space.
func TestArgumentsAreGluedExactly(t *testing.T) {
	pieces := []string{`{"q":"say \`, `"hi\" `, ` ", "u":"\u04`, `17"}`}
	frags := []Fragment{first(0, "c", "f", "")}
	want := ""
	for _, p := range pieces {
		frags = append(frags, piece(0, p))
		want += p
	}
	got := accumulate(frags...)
	if got[0].Arguments != want {
		t.Fatalf("arguments = %q, want %q", got[0].Arguments, want)
	}
}

// Calls can be asked for in the middle of a stream and the stream goes on:
// Calls gives a snapshot, it does not close the accumulator.
func TestCallsIsASnapshot(t *testing.T) {
	a := New()
	a.Add(first(0, "c", "f", `{"x":`))

	mid := a.Calls()
	if len(mid) != 1 || mid[0].Complete {
		t.Fatalf("mid-stream: %+v", mid)
	}

	a.Add(piece(0, `1}`))
	end := a.Calls()
	if len(end) != 1 || !end[0].Complete || end[0].Arguments != `{"x":1}` {
		t.Fatalf("end: %+v", end)
	}

	// the earlier snapshot is not changed by what came later
	if mid[0].Arguments != `{"x":` || mid[0].Complete {
		t.Fatalf("an earlier snapshot changed: %+v", mid[0])
	}
}

// Changing what Calls returned must not change the accumulator.
func TestCallsReturnsACopy(t *testing.T) {
	a := New()
	a.Add(first(0, "c", "f", `{}`))
	a.Calls()[0].Name = "hacked"
	if got := a.Calls()[0].Name; got != "f" {
		t.Fatalf("name = %q: the caller changed the accumulator's state", got)
	}
}

// Fragments of different calls with the same arguments text stay apart.
func TestSameArgumentsDifferentCalls(t *testing.T) {
	got := accumulate(
		first(0, "a", "f", `{"x":1}`),
		first(1, "b", "f", `{"x":1}`),
	)
	if len(got) != 2 || got[0].ID != "a" || got[1].ID != "b" {
		t.Fatalf("got %+v", got)
	}
}
