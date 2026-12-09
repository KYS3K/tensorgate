package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// result is what one run of the agent left behind
type result struct {
	Variant string   `json:"variant"`
	Case    string   `json:"case"`
	Rep     int      `json:"rep"`
	Pass    bool     `json:"pass"`
	Why     string   `json:"why,omitempty"`
	Answer  string   `json:"answer"`
	Calls   int      `json:"calls"`       // tool calls
	Errors  int      `json:"tool_errors"` // tool calls that came back as errors
	Tools   []string `json:"tools"`       // "name(args)" of every call, in order
	Turns   int      `json:"turns"`
	CostUSD float64  `json:"cost_usd"`
	Seconds float64  `json:"seconds"`
	Failure string   `json:"failure,omitempty"` // the run itself broke, not the answer
}

const systemPrompt = "You are helping to debug an LLM gateway called Tensorgate. Use the tools you have to answer from real data, " +
	"and follow the requested format of the answer exactly."

// ask runs the agent (Claude Code in print mode, with no tools but the MCP server under test) on one question.
// The trace is saved as it came, so a failure can be read, not just counted.
func ask(ctx context.Context, model, mcpConfig, question, traceFile string) result {
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()

	// an empty directory as the working one: no CLAUDE.md, no project settings, nothing of this repo
	dir, err := os.MkdirTemp("", "mcpeval-agent-")
	if err != nil {
		return result{Failure: err.Error()}
	}
	defer os.RemoveAll(dir)

	cmd := exec.CommandContext(ctx, "claude", "-p", question,
		"--model", model,
		"--output-format", "stream-json", "--verbose",
		"--strict-mcp-config", "--mcp-config", mcpConfig,
		"--tools", "", "--allowedTools", "mcp__tensorgate__*",
		"--setting-sources", "", "--disable-slash-commands", "--no-session-persistence",
		"--max-turns", "10",
		"--system-prompt", systemPrompt)
	cmd.Dir = dir
	out, err := cmd.Output()
	if werr := os.WriteFile(traceFile, out, 0o644); werr != nil {
		return result{Failure: werr.Error()}
	}

	res := parseTrace(out)
	res.Seconds = time.Since(start).Seconds()
	if err != nil && res.Answer == "" {
		res.Failure = fmt.Sprintf("claude: %v", err)
		var ee *exec.ExitError
		if errors.As(err, &ee) && len(ee.Stderr) > 0 {
			res.Failure += ": " + clip(string(ee.Stderr), 300)
		}
	}
	return res
}

func parseTrace(out []byte) result {
	var res result
	names := map[string]string{} // tool_use id -> "name(args)"
	sc := bufio.NewScanner(strings.NewReader(string(out)))
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	for sc.Scan() {
		var m struct {
			Type    string  `json:"type"`
			Result  string  `json:"result"`
			Turns   int     `json:"num_turns"`
			Cost    float64 `json:"total_cost_usd"`
			Message struct {
				Content []struct {
					Type    string          `json:"type"`
					ID      string          `json:"id"`
					Name    string          `json:"name"`
					Input   json.RawMessage `json:"input"`
					ToolUse string          `json:"tool_use_id"`
					IsError bool            `json:"is_error"`
				} `json:"content"`
			} `json:"message"`
		}
		if json.Unmarshal(sc.Bytes(), &m) != nil {
			continue
		}
		switch m.Type {
		case "assistant":
			for _, c := range m.Message.Content {
				if c.Type == "tool_use" {
					call := strings.TrimPrefix(c.Name, "mcp__tensorgate__") + string(c.Input)
					names[c.ID] = call
					res.Tools = append(res.Tools, call)
					res.Calls++
				}
			}
		case "user":
			for _, c := range m.Message.Content {
				if c.Type == "tool_result" && c.IsError {
					res.Errors++
				}
			}
		case "result":
			res.Answer, res.Turns, res.CostUSD = strings.TrimSpace(m.Result), m.Turns, m.Cost
		}
	}
	return res
}

func writeMCPConfig(dir, name, command string, args ...string) (string, error) {
	cfg := map[string]any{"mcpServers": map[string]any{"tensorgate": map[string]any{"command": command, "args": args}}}
	b, _ := json.Marshal(cfg)
	p := filepath.Join(dir, name)
	return p, os.WriteFile(p, b, 0o644)
}
