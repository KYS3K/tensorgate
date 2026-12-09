// Command mcp (evals/mcp) measures how well an AI agent can use the Tensorgate MCP tools.
//
// It builds real gateway situations (a slow replica, a replica that was taken out, failures that the journal has
// already forgotten...), asks a question about each, lets Claude Code answer it with nothing but the tools under
// test, and checks the answer with code. Every case runs several times, because the answer of a model is not
// the same twice, and the report looks at what changed between toolsets, not at one percentage.
//
//	go run ./evals/mcp                        # the naive toolset and the real one, 8 cases x 3 runs
//	go run ./evals/mcp -variants real -label v2
//	go run ./evals/mcp report runs/a/results.json runs/b/results.json
//
// It needs the claude command (Claude Code) logged in: each run is a short headless session, a fraction of a cent on a small model.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "naive-server": // the "before" toolset, started by the agent as an MCP server
			fs := flag.NewFlagSet("naive-server", flag.ExitOnError)
			adminURL := fs.String("admin-url", "", "")
			_ = fs.Parse(os.Args[2:])
			if err := serveNaive(context.Background(), *adminURL); err != nil {
				log.Fatal(err)
			}
			return
		case "report":
			var all []result
			for _, f := range os.Args[2:] {
				all = append(all, load(f)...)
			}
			fmt.Print(report(all))
			return
		}
	}

	model := flag.String("model", "haiku", "model of the agent under test; a small one shows weak tool design more")
	repeat := flag.Int("repeat", 3, "runs per case and toolset")
	parallel := flag.Int("parallel", 4, "agent runs at the same time")
	variants := flag.String("variants", "naive,real", "toolsets to compare: naive, real")
	only := flag.String("cases", "", "comma-separated case ids, empty for all")
	label := flag.String("label", "", "name of this run, added to the toolset names in the report")
	outDir := flag.String("out", "evals/mcp/runs", "where the traces and the results go")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, *model, *repeat, *parallel, strings.Split(*variants, ","), *only, *label, *outDir); err != nil {
		log.Fatal(err)
	}
}

type job struct {
	variant string
	tc      testCase
	rep     int
}

func run(ctx context.Context, model string, repeat, parallel int, variants []string, only, label, outDir string) error {
	if _, err := os.Stat("cmd/tensorgate-mcp"); err != nil {
		return fmt.Errorf("run it from the repository root (go run ./evals/mcp): %w", err)
	}
	var chosen []testCase
	for _, c := range cases {
		if only == "" || slices.Contains(strings.Split(only, ","), c.ID) {
			chosen = append(chosen, c)
		}
	}
	if len(chosen) == 0 {
		return fmt.Errorf("no case matches -cases %q", only)
	}

	for _, v := range variants {
		if v != "naive" && v != "real" {
			return fmt.Errorf("unknown toolset %q, the toolsets are naive and real", v)
		}
	}
	dir := filepath.Join(outDir, time.Now().Format("20060102-150405")+nonEmpty("-", label))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}

	// the server under test is built from the current source, so a run always measures the code as it is
	realBin := filepath.Join(dir, "tensorgate-mcp")
	if out, err := exec.Command("go", "build", "-o", realBin, "./cmd/tensorgate-mcp").CombinedOutput(); err != nil {
		return fmt.Errorf("build tensorgate-mcp: %v\n%s", err, out)
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}

	built := map[string]*scenario{}
	for _, c := range chosen {
		if built[c.Scenario] != nil {
			continue
		}
		s, err := scenarios[c.Scenario]()
		if err != nil {
			return fmt.Errorf("scenario %s: %w", c.Scenario, err)
		}
		defer s.Close()
		built[c.Scenario] = s
		log.Printf("scenario %s is up: %v %v", c.Scenario, s.Names, s.Facts)
	}

	// written once before the runs: parallel runs rewriting one file could hand claude a half-written config
	configs := map[string]string{}
	for name, s := range built {
		for _, v := range variants {
			var cfg string
			var err error
			file := fmt.Sprintf("mcp-%s-%s.json", v, name)
			switch v {
			case "naive":
				cfg, err = writeMCPConfig(dir, file, self, "naive-server", "-admin-url", s.AdminURL)
			case "real":
				cfg, err = writeMCPConfig(dir, file, realBin, "-admin-url", s.AdminURL)
			default:
				err = fmt.Errorf("unknown toolset %q", v)
			}
			if err != nil {
				return err
			}
			configs[v+"/"+name] = cfg
		}
	}

	var jobs []job
	for rep := 1; rep <= repeat; rep++ {
		for _, tc := range chosen {
			for _, v := range variants {
				jobs = append(jobs, job{v, tc, rep})
			}
		}
	}

	var (
		mu      sync.Mutex
		results []result
		wg      sync.WaitGroup
		sem     = make(chan struct{}, parallel)
	)
	for _, j := range jobs {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			if ctx.Err() != nil {
				return
			}
			s := built[j.tc.Scenario]
			r := ask(ctx, model, configs[j.variant+"/"+j.tc.Scenario], j.tc.Question(s),
				filepath.Join(dir, fmt.Sprintf("%s-%s-%d.jsonl", j.variant, j.tc.ID, j.rep)))
			r.Variant, r.Case, r.Rep = nonEmpty("", label, "/")+j.variant, j.tc.ID, j.rep
			if r.Failure == "" {
				r.Why = j.tc.Check(s, r.Answer)
				r.Pass = r.Why == ""
			}
			mu.Lock()
			results = append(results, r)
			mu.Unlock()
			log.Printf("%-12s %-20s #%d pass=%-5v calls=%d err=%d  %q", r.Variant, r.Case, r.Rep, r.Pass, r.Calls, r.Errors, clip(r.Answer, 60))
		}()
	}
	wg.Wait()

	b, _ := json.MarshalIndent(results, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "results.json"), b, 0o644); err != nil {
		return err
	}
	rep := report(results)
	_ = os.WriteFile(filepath.Join(dir, "report.md"), []byte(rep), 0o644)
	fmt.Print(rep)
	fmt.Println("\ntraces and results:", dir)
	return nil
}

func load(path string) []result {
	b, err := os.ReadFile(path)
	if err != nil {
		log.Fatal(err)
	}
	var rs []result
	if err := json.Unmarshal(b, &rs); err != nil {
		log.Fatalf("%s: %v", path, err)
	}
	return rs
}

// nonEmpty joins the parts with a prefix and a suffix only when the middle is not empty
func nonEmpty(prefix string, parts ...string) string {
	if len(parts) == 0 || parts[0] == "" {
		return ""
	}
	return prefix + strings.Join(parts, "")
}

func clip(s string, n int) string {
	s = strings.ReplaceAll(s, "\n", " ")
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}
