package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/kokinedo/rewind/internal/core"
)

// ClaudeCLI is a real LLM behind the Model interface. It shells out to the
// locally installed `claude` CLI in print mode, which authenticates with the
// user's existing login, so no API key is involved.
//
// It is nondeterministic, and that is fine: the engine journals whatever it
// answers and only ever acts on the journaled answer. A crash between the
// call and the commit simply asks again.
type ClaudeCLI struct {
	// Binary defaults to "claude". ModelFlag, if set, is passed as --model.
	Binary    string
	ModelFlag string
	Timeout   time.Duration
}

// ClaudeCLIName is the model name runs use to select this provider.
const ClaudeCLIName = "claude-cli"

func (c ClaudeCLI) Name() string { return ClaudeCLIName }

// Prompt renders the decision prompt for a request. Exported for tests.
func Prompt(req core.ModelRequest) string {
	var b strings.Builder
	b.WriteString("You are the decision step of a customer-refund agent. Decide the single next action.\n\n")
	b.WriteString("Rules: look up the order before anything else. Check policy and customer risk before moving money. ")
	b.WriteString("Refund at most once. After a successful refund post it to the ledger, email the customer, update the ticket, then finish.\n\n")
	fmt.Fprintf(&b, "Ticket:\n%s\n\nTools:\n", core.Canonical(req.Input))
	for _, t := range req.Tools {
		fmt.Fprintf(&b, "- %s (%s): %s Example args: %s\n", t.Name, t.Effect, t.Description, t.ArgsExample)
	}
	b.WriteString("\nSteps so far:\n")
	if len(req.History) == 0 {
		b.WriteString("(none)\n")
	}
	for _, e := range req.History {
		if e.Kind == core.KindTool {
			var r core.ToolRequestRecord
			_ = json.Unmarshal(e.Request, &r)
			fmt.Fprintf(&b, "%d. called %s with %s -> %s\n", e.Seq, e.Name, core.Canonical(r.Args), core.Canonical(e.Result))
		}
	}
	b.WriteString("\nAnswer with exactly one JSON object and nothing else. Either\n")
	b.WriteString(`{"thought":"<one sentence>","tool":"<tool name>","args":{...}}` + "\nor, when everything is done,\n")
	b.WriteString(`{"thought":"<one sentence>","finish":true,"output":{"decision":"resolved|escalated|declined","refunded_cents":<int>}}` + "\n")
	return b.String()
}

// ParseAction extracts the first JSON object from model output.
func ParseAction(out string) (core.Action, error) {
	start := strings.Index(out, "{")
	if start < 0 {
		return core.Action{}, errors.New("no JSON object in model output")
	}
	dec := json.NewDecoder(strings.NewReader(out[start:]))
	var a core.Action
	if err := dec.Decode(&a); err != nil {
		return core.Action{}, fmt.Errorf("model output is not a JSON action: %w", err)
	}
	return a, a.Validate()
}

// Next implements core.Model.
func (c ClaudeCLI) Next(ctx context.Context, req core.ModelRequest) (core.Action, error) {
	bin := c.Binary
	if bin == "" {
		bin = "claude"
	}
	timeout := c.Timeout
	if timeout == 0 {
		timeout = 3 * time.Minute
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	args := []string{"-p", "--output-format", "text"}
	if c.ModelFlag != "" {
		args = append(args, "--model", c.ModelFlag)
	}
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Stdin = strings.NewReader(Prompt(req))
	// Run from a neutral directory so the CLI does not load project context.
	cmd.Dir = os.TempDir()
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return core.Action{}, fmt.Errorf("claude cli: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	return ParseAction(stdout.String())
}
