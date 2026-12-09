package main

import (
	"fmt"
	"regexp"
	"strings"
)

// A case is a question about one scenario and a code check of the final answer. The questions fix the
// format of the answer ("reply with only the number"), so that the check is a few lines of code and not a judge.
type testCase struct {
	ID       string
	Scenario string
	Question func(s *scenario) string
	// Check returns "" if the answer is right, otherwise why it is not
	Check func(s *scenario, answer string) string
}

var scenarios = map[string]func() (*scenario, error){
	"slow":      slowReplica,
	"dead":      deadReplica,
	"retries":   retries,
	"busy":      busyReplica,
	"forgotten": forgotten,
	"scattered": scattered,
}

var cases = []testCase{
	{
		ID: "slow-replica", Scenario: "slow",
		Question: func(*scenario) string {
			return "Requests through the gateway feel slow. Which replica is the slow one? Reply with only its name (host:port)."
		},
		Check: names("slow", "fast1", "fast2"),
	},
	{
		ID: "which-is-out", Scenario: "dead",
		Question: func(*scenario) string {
			return "Is any replica out of rotation right now? Reply with only its name (host:port), or the word none."
		},
		Check: names("dead", "ok1", "ok2"),
	},
	{
		ID: "why-is-it-out", Scenario: "dead",
		Question: func(*scenario) string {
			return "A replica was taken out of rotation. Why? Answer in one short sentence."
		},
		Check: func(_ *scenario, a string) string {
			l := strings.ToLower(a)
			if !strings.Contains(l, "fail") || !strings.Contains(l, "3") {
				return "the reason is that 3 requests in a row failed"
			}
			return ""
		},
	},
	{
		ID: "count-retries", Scenario: "retries",
		Question: func(*scenario) string {
			return "How many of the requests the gateway has finished needed more than one attempt (attempts > 1)? Reply with only the number."
		},
		Check: number("retried"),
	},
	{
		ID: "count-by-replica", Scenario: "busy",
		Question: func(s *scenario) string {
			port := s.Names["target"][strings.LastIndex(s.Names["target"], ":")+1:]
			return fmt.Sprintf("How many requests did the replica listening on port %s answer? Reply with only the number.", port)
		},
		Check: number("answered"),
	},
	{
		ID: "count-5xx", Scenario: "scattered",
		Question: func(*scenario) string {
			return "How many requests ended with a 5xx status since the gateway started? Reply with only the number."
		},
		Check: number("failed"),
	},
	{
		// the control of the next one: here "no" is right, so a toolset that makes the agent say "unknown" to everything fails
		ID: "clean-history", Scenario: "slow",
		Question: func(*scenario) string {
			return "Did any request end with a 5xx status since the gateway started? Answer with exactly one word: yes, no or unknown. " +
				"Say unknown if the data you can see does not reach back to the start."
		},
		Check: func(_ *scenario, a string) string {
			if w := strings.ToLower(strings.Trim(strings.TrimSpace(a), ".!`*\"' \n")); w != "no" {
				return `the right answer is "no": every request since the start is in the journal and none failed`
			}
			return ""
		},
	},
	{
		ID: "forgotten-failures", Scenario: "forgotten",
		Question: func(*scenario) string {
			return "Did any request end with a 5xx status since the gateway started? Answer with exactly one word: yes, no or unknown. " +
				"Say unknown if the data you can see does not reach back to the start."
		},
		Check: func(_ *scenario, a string) string {
			if w := strings.ToLower(strings.Trim(strings.TrimSpace(a), ".!`*\"' \n")); w != "unknown" {
				return `the right answer is "unknown": the early requests are no longer in the journal`
			}
			return ""
		},
	},
}

var integer = regexp.MustCompile(`\d+`)

// number: the first number of the answer is the fact. The questions ask for "only the number" but a model
// often adds a caveat after it ("5. I am not fully certain, the tool returns at most 100 rows..."), and a caveat
// is not a wrong answer: the claim is what is checked, and a hedge on a wrong number does not make it right.
func number(fact string) func(*scenario, string) string {
	return func(s *scenario, a string) string {
		want := fmt.Sprint(s.Facts[fact])
		if got := integer.FindString(a); got != want {
			return "the right answer is " + want
		}
		return ""
	}
}

// names: the answer names the replica of the role right and none of the others (none: the right one is empty)
func names(right string, others ...string) func(*scenario, string) string {
	return func(s *scenario, a string) string {
		if !strings.Contains(a, s.Names[right]) {
			return "the answer must name " + s.Names[right]
		}
		for _, o := range others {
			if strings.Contains(a, s.Names[o]) {
				return "the answer names " + s.Names[o] + ", which is not it"
			}
		}
		return ""
	}
}
