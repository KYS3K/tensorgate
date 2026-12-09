package main

import (
	"fmt"
	"slices"
	"strings"
)

// report reads the runs the way the notes on small evals say to: per case, how many of the repeats passed,
// which cases flipped between toolsets, which are unstable. A percentage over a few cases is noise.
func report(rs []result) string {
	var variants, cases []string
	by := map[string]map[string][]result{} // variant -> case -> runs
	for _, r := range rs {
		if by[r.Variant] == nil {
			by[r.Variant] = map[string][]result{}
			variants = append(variants, r.Variant)
		}
		if !slices.Contains(cases, r.Case) {
			cases = append(cases, r.Case)
		}
		by[r.Variant][r.Case] = append(by[r.Variant][r.Case], r)
	}
	// the toolset to compare against goes first, whatever order the goroutines finished in
	slices.SortStableFunc(variants, func(a, b string) int {
		return strings.Compare(variantKey(a), variantKey(b))
	})
	slices.SortStableFunc(cases, func(a, b string) int { return strings.Compare(order(a), order(b)) })

	state := func(v, c string) (pass, n int) {
		for _, r := range by[v][c] {
			n++
			if r.Pass {
				pass++
			}
		}
		return
	}

	var b strings.Builder
	b.WriteString("## Result per case (runs passed / runs)\n\n| case |")
	for _, v := range variants {
		fmt.Fprintf(&b, " %s |", v)
	}
	b.WriteString("\n|---|")
	for range variants {
		b.WriteString("---|")
	}
	b.WriteString("\n")
	for _, c := range cases {
		fmt.Fprintf(&b, "| %s |", c)
		for _, v := range variants {
			p, n := state(v, c)
			mark := ""
			if p > 0 && p < n {
				mark = " ~"
			}
			fmt.Fprintf(&b, " %d/%d%s |", p, n, mark)
		}
		b.WriteString("\n")
	}
	b.WriteString("\n`~` marks an unstable case: the same question gave different verdicts.\n")

	b.WriteString("\n## Totals and cost of the tools\n\n| toolset | passed | tool calls per run | tool errors per run | turns per run | cost per run |\n|---|---|---|---|---|---|\n")
	for _, v := range variants {
		var pass, n, calls, errs, turns int
		var cost float64
		for _, c := range cases {
			for _, r := range by[v][c] {
				n++
				calls += r.Calls
				errs += r.Errors
				turns += r.Turns
				cost += r.CostUSD
				if r.Pass {
					pass++
				}
			}
		}
		if n == 0 {
			continue
		}
		fmt.Fprintf(&b, "| %s | %d/%d | %.1f | %.2f | %.1f | $%.4f |\n", v, pass, n, float64(calls)/float64(n), float64(errs)/float64(n), float64(turns)/float64(n), cost/float64(n))
	}

	if len(variants) > 1 {
		for i := 1; i < len(variants); i++ {
			base, v := variants[i-1], variants[i]
			var fixed, broke, same []string
			for _, c := range cases {
				p0, n0 := state(base, c)
				p1, n1 := state(v, c)
				if n0 == 0 || n1 == 0 {
					continue
				}
				switch s0, s1 := verdict(p0, n0), verdict(p1, n1); {
				case !s0 && s1:
					fixed = append(fixed, c)
				case s0 && !s1:
					broke = append(broke, c)
				default:
					same = append(same, c)
				}
			}
			fmt.Fprintf(&b, "\n## Flips: %s -> %s (a case passes if most of its runs do)\n\n", base, v)
			fmt.Fprintf(&b, "- fixed: %s\n- broke: %s\n- unchanged: %s\n", list(fixed), list(broke), list(same))
		}
	}

	b.WriteString("\n## Failed runs\n\n")
	n := 0
	for _, v := range variants {
		for _, c := range cases {
			for _, r := range by[v][c] {
				if r.Pass {
					continue
				}
				n++
				why := r.Why
				if r.Failure != "" {
					why = "the run broke: " + r.Failure
				}
				fmt.Fprintf(&b, "- **%s / %s #%d**: answered %q. %s Tools: %s\n", v, c, r.Rep, clip(r.Answer, 100), why, clip(strings.Join(r.Tools, " -> "), 240))
			}
		}
	}
	if n == 0 {
		b.WriteString("none\n")
	}
	return b.String()
}

func variantKey(v string) string {
	if strings.HasSuffix(v, "naive") {
		return "0" + v
	}
	return "1" + v
}

func verdict(pass, n int) bool { return pass*2 > n }

func list(s []string) string {
	if len(s) == 0 {
		return "none"
	}
	return strings.Join(s, ", ")
}

// the order of the cases in the report is the order they are written in
func order(c string) string {
	for i, tc := range casesInOrder() {
		if tc == c {
			return fmt.Sprintf("%03d", i)
		}
	}
	return "999" + c
}

func casesInOrder() []string {
	ids := make([]string, len(cases))
	for i, c := range cases {
		ids[i] = c.ID
	}
	return ids
}
