package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/kokinedo/rewind/internal/agent"
	"github.com/kokinedo/rewind/internal/api"
	"github.com/kokinedo/rewind/internal/core"
	"github.com/kokinedo/rewind/internal/supervisor"
)

// sampleTicket is the default input: a $184.00 damage claim, which is over
// the policy's $100.00 auto-approve limit, so the two models disagree on it.
var sampleTicket = agent.SampleTicket()

func call(base, method, path string, body, out any) error {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, base+path, rd)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("%w (is the server running? try `rewind dev`)", err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		var e struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(data, &e) == nil && e.Error != "" {
			return errors.New(e.Error)
		}
		return fmt.Errorf("%s %s: %s", method, path, resp.Status)
	}
	if out != nil {
		return json.Unmarshal(data, out)
	}
	return nil
}

// positional pulls the first non-flag argument out of args so that both
// "get <id> --json" and "get --json <id>" work with the flag package.
func positional(args []string) (string, []string) {
	boolFlags := map[string]bool{"wait": true, "json": true, "h": true, "help": true}
	for i := 0; i < len(args); i++ {
		a := args[i]
		if !strings.HasPrefix(a, "-") {
			return a, append(append([]string{}, args[:i]...), args[i+1:]...)
		}
		name := strings.TrimLeft(a, "-")
		if !strings.Contains(name, "=") && !boolFlags[name] {
			i++ // skip this flag's value
		}
	}
	return "", args
}

func cmdRun(args []string) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	base := fs.String("api", defaultAPI, "API base URL")
	model := fs.String("model", "careful", "careful, fast or claude-cli")
	seed := fs.Int64("seed", 1, "seed for the scripted models")
	input := fs.String("input", "", "run input as JSON (default: a sample refund ticket)")
	wait := fs.Bool("wait", false, "stream progress until the run ends")
	if err := fs.Parse(args); err != nil {
		return err
	}
	req := api.StartRequest{Model: *model, Seed: *seed, Input: core.MustJSON(sampleTicket)}
	if *input != "" {
		req.Input = json.RawMessage(*input)
	}
	var run core.Run
	if err := call(*base, "POST", "/v1/runs", req, &run); err != nil {
		return err
	}
	fmt.Println(run.ID)
	if *wait {
		return watch(*base, run.ID)
	}
	return nil
}

func cmdFork(args []string) error {
	id, args := positional(args)
	fs := flag.NewFlagSet("fork", flag.ContinueOnError)
	base := fs.String("api", defaultAPI, "API base URL")
	at := fs.Int("at", 0, "number of steps to inherit; the fork starts executing at this step")
	model := fs.String("model", "", "model for the fork (default: the parent's)")
	input := fs.String("input", "", "replacement run input as JSON")
	override := fs.String("override", "", "shorthand: copy the parent's input and set operator_override (e.g. approve_full)")
	wait := fs.Bool("wait", false, "stream progress until the fork ends")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if id == "" {
		return errors.New("usage: rewind fork <run> --at N [--model fast] [--override approve_full] [--wait]")
	}
	body := api.ForkBody{AtSeq: *at, Model: *model}
	if *input != "" {
		body.Input = json.RawMessage(*input)
	}
	if *override != "" {
		var view api.RunView
		if err := call(*base, "GET", "/v1/runs/"+id, nil, &view); err != nil {
			return err
		}
		var tk agent.Ticket
		_ = json.Unmarshal(view.Run.Input, &tk)
		tk.OperatorOverride = *override
		body.Input = core.MustJSON(tk)
	}
	var run core.Run
	if err := call(*base, "POST", "/v1/runs/"+id+"/fork", body, &run); err != nil {
		return err
	}
	fmt.Println(run.ID)
	if *wait {
		return watch(*base, run.ID)
	}
	return nil
}

func cmdList(args []string) error {
	fs := flag.NewFlagSet("list", flag.ContinueOnError)
	base := fs.String("api", defaultAPI, "API base URL")
	status := fs.String("status", "", "filter by status")
	limit := fs.Int("limit", 30, "max runs")
	if err := fs.Parse(args); err != nil {
		return err
	}
	var out struct {
		Runs []core.Run `json:"runs"`
	}
	if err := call(*base, "GET", fmt.Sprintf("/v1/runs?status=%s&limit=%d", *status, *limit), nil, &out); err != nil {
		return err
	}
	fmt.Printf("%-18s %-10s %-11s %5s %5s  %s\n", "RUN", "STATUS", "MODEL", "STEPS", "FENCE", "FORKED FROM")
	for _, r := range out.Runs {
		from := "-"
		if r.ParentID != "" {
			from = fmt.Sprintf("%s at step %d", r.ParentID, r.ForkSeq)
		}
		fmt.Printf("%-18s %-10s %-11s %5d %5d  %s\n", r.ID, r.Status, r.Model, r.NextSeq, r.Fence, from)
	}
	return nil
}

func short(b json.RawMessage, n int) string {
	s := string(core.Canonical(b))
	if len(s) > n {
		return s[:n-1] + "…"
	}
	return s
}

func cmdGet(args []string) error {
	id, args := positional(args)
	fs := flag.NewFlagSet("get", flag.ContinueOnError)
	base := fs.String("api", defaultAPI, "API base URL")
	upto := fs.Int("upto", -1, "show the run as it was after this many steps")
	asJSON := fs.Bool("json", false, "print the raw API response")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if id == "" {
		return errors.New("usage: rewind get <run> [--upto N] [--json]")
	}
	path := "/v1/runs/" + id
	if *upto >= 0 {
		path += fmt.Sprintf("?upto=%d", *upto)
	}
	var view api.RunView
	if err := call(*base, "GET", path, nil, &view); err != nil {
		return err
	}
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(view)
	}
	r := view.Run
	fmt.Printf("%s  %s  model=%s  seed=%d  fence=%d\n", r.ID, r.Status, r.Model, r.Seed, r.Fence)
	if r.ParentID != "" {
		fmt.Printf("forked from %s at step %d (steps 0..%d are shared, not copied)\n", r.ParentID, r.ForkSeq, r.ForkSeq-1)
	}
	fmt.Printf("input   %s\n\n", core.Canonical(r.Input))
	fmt.Printf("%4s  %-5s %-16s %-6s %5s  %s\n", "STEP", "KIND", "NAME", "WORKER", "FENCE", "DETAIL")
	for _, e := range view.Journal {
		mark := " "
		if e.RunID != r.ID {
			mark = "^" // inherited from an ancestor
		}
		detail := ""
		if e.Kind == core.KindModel {
			act, _ := core.ActionOf(e)
			if act.Finish {
				detail = "finish: " + act.Thought
			} else {
				detail = fmt.Sprintf("-> %s  %q", act.Tool, act.Thought)
			}
		} else {
			detail = short(e.Result, 90)
		}
		if len(detail) > 110 {
			detail = detail[:109] + "…"
		}
		fmt.Printf("%3d%s  %-5s %-16s %-6s %5d  %s\n", e.Seq, mark, e.Kind, e.Name, e.WorkerID, e.Fence, detail)
	}
	if r.ParentID != "" {
		fmt.Println("\n^ = inherited from an ancestor run")
	}
	if len(r.Output) > 0 {
		fmt.Printf("\noutput  %s\n", core.Canonical(r.Output))
	}
	if r.Error != "" {
		fmt.Printf("\nerror   %s\n", r.Error)
	}
	for _, f := range view.Forks {
		fmt.Printf("fork    %s at step %d, model %s, %s\n", f.ID, f.ForkSeq, f.Model, f.Status)
	}
	return nil
}

func cmdWatch(args []string) error {
	id, args := positional(args)
	fs := flag.NewFlagSet("watch", flag.ContinueOnError)
	base := fs.String("api", defaultAPI, "API base URL")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if id == "" {
		return errors.New("usage: rewind watch <run>")
	}
	return watch(*base, id)
}

// watch prints a run's server-sent events until the stream ends.
func watch(base, id string) error {
	resp, err := http.Get(base + "/v1/runs/" + id + "/events")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("watch: %s", resp.Status)
	}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	event := ""
	for sc.Scan() {
		line := sc.Text()
		switch {
		case strings.HasPrefix(line, "event: "):
			event = line[7:]
		case strings.HasPrefix(line, "data: "):
			if event == "end" {
				fmt.Printf("  %s\n", line[6:])
				return nil
			}
			var ev core.Event
			if json.Unmarshal([]byte(line[6:]), &ev) != nil {
				continue
			}
			fmt.Printf("  %s  step %-2d %-22s %-4s fence %d  %s\n", ev.At.Format("15:04:05.000"), ev.Seq, ev.Type, ev.WorkerID, ev.Fence, short(ev.Data, 70))
		}
	}
	return sc.Err()
}

func cmdVerify(args []string) error {
	id, args := positional(args)
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	base := fs.String("api", defaultAPI, "API base URL")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if id == "" {
		return errors.New("usage: rewind verify <run>")
	}
	var res api.VerifyResult
	if err := call(*base, "GET", "/v1/runs/"+id+"/verify", nil, &res); err != nil {
		return err
	}
	fmt.Printf("%s: %d steps, %d model decisions re-derived from the journal, %d not scripted (skipped)\n", res.RunID, res.Entries, res.Verified, res.Skipped)
	for _, p := range res.Problems {
		fmt.Println("  PROBLEM:", p)
	}
	if !res.OK {
		return errors.New("journal does not verify")
	}
	fmt.Println("ok: the journal is self-consistent")
	return nil
}

func cmdWorkers(args []string) error {
	fs := flag.NewFlagSet("workers", flag.ContinueOnError)
	base := fs.String("api", defaultAPI, "API base URL")
	if err := fs.Parse(args); err != nil {
		return err
	}
	var out struct {
		Workers []supervisor.Info `json:"workers"`
	}
	if err := call(*base, "GET", "/v1/workers", nil, &out); err != nil {
		return err
	}
	fmt.Printf("%-6s %-8s %7s %6s %5s\n", "WORKER", "STATE", "PID", "STARTS", "KILLS")
	for _, w := range out.Workers {
		fmt.Printf("%-6s %-8s %7d %6d %5d\n", w.ID, w.State, w.PID, w.Starts, w.Kills)
	}
	return nil
}

func cmdKill(args []string) error {
	id, args := positional(args)
	fs := flag.NewFlagSet("kill", flag.ContinueOnError)
	base := fs.String("api", defaultAPI, "API base URL")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if id == "" {
		return errors.New("usage: rewind kill <worker>")
	}
	var out struct {
		Killed string   `json:"killed"`
		Runs   []string `json:"runs_in_flight"`
	}
	if err := call(*base, "POST", "/v1/admin/workers/"+id+"/kill", nil, &out); err != nil {
		return err
	}
	fmt.Printf("killed %s; runs it was holding: %v\n", out.Killed, out.Runs)
	return nil
}
