package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/kokinedo/rewind/internal/agent"
	"github.com/kokinedo/rewind/internal/api"
	"github.com/kokinedo/rewind/internal/chaos"
	"github.com/kokinedo/rewind/internal/core"
	"github.com/kokinedo/rewind/internal/effects"
	"github.com/kokinedo/rewind/internal/invariants"
	"github.com/kokinedo/rewind/internal/pgutil"
	"github.com/kokinedo/rewind/internal/store/pgstore"
	"github.com/kokinedo/rewind/internal/supervisor"
)

// Recording is the file the static demo replays. Everything in it was read
// back from a real execution: the journal and events from Postgres through
// the API, the effect records from the effect service.
type Recording struct {
	Meta RecordingMeta `json:"meta"`
	Root string        `json:"root"`
	Runs []RecordedRun `json:"runs"`
}

// RecordingMeta says how the recording was made.
type RecordingMeta struct {
	RecordedAt string          `json:"recorded_at"`
	Platform   string          `json:"platform"`
	GoVersion  string          `json:"go_version"`
	Commit     string          `json:"commit,omitempty"`
	Postgres   string          `json:"postgres"`
	Workers    int             `json:"workers"`
	LeaseTTLMS int64           `json:"lease_ttl_ms"`
	HoldTool   string          `json:"hold_tool"`
	HoldMS     int64           `json:"hold_ms"`
	Notes      []string        `json:"notes"`
	Tools      []core.ToolSpec `json:"tools"`
	Invariants struct {
		Checked    int `json:"rules_checked"`
		Violations int `json:"violations"`
	} `json:"invariants"`
}

// RecordedRun is one run (the original or a fork) with everything observed.
type RecordedRun struct {
	Label   string                `json:"label"`
	Blurb   string                `json:"blurb"`
	Run     core.Run              `json:"run"`
	Journal []core.Entry          `json:"journal"`
	Events  []core.Event          `json:"events"`
	Local   []core.LocalEffectRow `json:"local_effects"`
	Effects []effects.Record      `json:"effects"`
}

func cmdRecordDemo(args []string) error {
	fs := flag.NewFlagSet("record-demo", flag.ContinueOnError)
	outDir := fs.String("out", "demo", "directory to write recording.json and recording.js into")
	baseDSN := fs.String("dsn", defaultDSN, "any database on the target server; fresh demo databases are created next to it")
	apiAddr := fs.String("addr", "127.0.0.1:18131", "API address to record on")
	fxAddr := fs.String("effects-addr", "127.0.0.1:18132", "effect service address to record on")
	if err := fs.Parse(args); err != nil {
		return err
	}
	ctx, cancel := contextWithTimeout(5 * time.Minute)
	defer cancel()

	const (
		workers  = 3
		leaseTTL = 3 * time.Second
		holdTool = "payments.refund"
		holdFor  = 1500 * time.Millisecond
	)
	dsn, _ := pgutil.WithDatabase(*baseDSN, "rewind_demo")
	fxDSN, _ := pgutil.WithDatabase(*baseDSN, "rewind_demo_fx")
	for _, d := range []string{dsn, fxDSN} {
		if err := pgutil.RecreateDatabase(ctx, d); err != nil {
			return fmt.Errorf("postgres: %w (start it with `docker compose up -d`)", err)
		}
	}
	apiURL, fxURL := "http://"+*apiAddr, "http://"+*fxAddr
	sup := &supervisor.Supervisor{Binary: selfBinary()}
	defer sup.StopAll()
	if err := sup.Start("effectd", "effectd", "--addr", *fxAddr, "--dsn", fxDSN, "--latency", "60ms-140ms", "--supervised"); err != nil {
		return err
	}
	// A real server supervising real worker processes. The only unusual
	// settings are a slower scripted model (so steps take visible time) and
	// the hold that keeps the refund step open between "effect applied" and
	// "step journaled" long enough to kill the worker inside that window.
	if err := sup.Start("server", "server", "--addr", *apiAddr, "--dsn", dsn, "--effects-url", fxURL,
		"--workers", fmt.Sprint(workers), "--slots", "1", "--model-latency", "350ms-900ms",
		"--lease-ttl", leaseTTL.String(), "--heartbeat", "500ms", "--poll", "100ms", "--restart-after", "7s",
		"--hold-tool", holdTool, "--hold-for", holdFor.String()); err != nil {
		return err
	}
	for _, u := range []string{fxURL + "/healthz", apiURL + "/healthz"} {
		if err := waitFor(ctx, 20*time.Second, func() bool { return call(u[:strings.LastIndex(u, "/")], "GET", "/healthz", nil, nil) == nil }); err != nil {
			return fmt.Errorf("%s did not come up", u)
		}
	}
	fx := &effects.Client{BaseURL: fxURL}
	get := func(id string) (api.RunView, error) {
		var v api.RunView
		return v, call(apiURL, "GET", "/v1/runs/"+id, nil, &v)
	}
	waitDone := func(id string) error {
		return waitFor(ctx, 90*time.Second, func() bool {
			v, err := get(id)
			return err == nil && v.Run.Status.Terminal()
		})
	}

	// 1. The original run, on the careful model.
	fmt.Println("recording: starting the original run (careful)")
	var root core.Run
	if err := call(apiURL, "POST", "/v1/runs", api.StartRequest{ID: "run_original", Model: "careful", Seed: 1, Input: core.MustJSON(agent.SampleTicket())}, &root); err != nil {
		return err
	}
	// 2. Kill the worker after the payment service has applied the refund
	// and before the step is journaled.
	var victim string
	err := waitFor(ctx, 60*time.Second, func() bool {
		recs, _ := fx.List(ctx)
		v, err := get(root.ID)
		if err != nil || len(recs) != 1 || len(v.Journal) != 7 {
			return false
		}
		victim = v.Run.LeaseOwner
		return victim != ""
	})
	if err != nil {
		return errors.New("never reached the refund step")
	}
	time.Sleep(300 * time.Millisecond)
	fmt.Printf("recording: the refund is applied but not journaled; killing %s\n", victim)
	if err := call(apiURL, "POST", "/v1/admin/workers/"+victim+"/kill", nil, nil); err != nil {
		return err
	}
	if err := waitDone(root.ID); err != nil {
		return errors.New("the original run did not complete after the kill")
	}

	// 3. Three forks of the finished run.
	var tk agent.Ticket
	_ = json.Unmarshal(root.Input, &tk)
	tk.OperatorOverride = "approve_full"
	forks := []struct {
		body         api.ForkBody
		label, blurb string
	}{
		{api.ForkBody{ID: "fork_at2_fast", AtSeq: 2, Model: "fast"}, "Fork at step 2 → fast",
			"Same ticket, same order lookup, but the fast model takes over before any policy or risk check."},
		{api.ForkBody{ID: "fork_at6_override", AtSeq: 6, Input: core.MustJSON(tk)}, "Fork at step 6 → careful, changed input",
			"Same model, but the input now carries an operator override, added after the risk check had already been recorded."},
		{api.ForkBody{ID: "fork_at8_fast", AtSeq: 8, Model: "fast"}, "Fork at step 8 → fast",
			"The fast model takes over after the capped refund was already made. The refund is inherited, not repeated."},
	}
	for _, f := range forks {
		fmt.Printf("recording: %s\n", f.label)
		var run core.Run
		if err := call(apiURL, "POST", "/v1/runs/"+root.ID+"/fork", f.body, &run); err != nil {
			return err
		}
		if err := waitDone(run.ID); err != nil {
			return fmt.Errorf("fork %s did not complete", run.ID)
		}
	}

	// 4. Read everything back and check it before publishing it.
	store, err := pgstore.Open(ctx, dsn)
	if err != nil {
		return err
	}
	defer store.Close()
	world, err := chaos.Collect(ctx, store, fx)
	if err != nil {
		return err
	}
	violations := invariants.Check(world)
	for _, v := range violations {
		fmt.Println("  VIOLATION:", v)
	}
	if len(violations) > 0 {
		return errors.New("the recorded world violates invariants; not writing a recording")
	}

	rec := Recording{Root: root.ID}
	rec.Meta.RecordedAt = time.Now().UTC().Format(time.RFC3339)
	rec.Meta.Platform = runtime.GOOS + "/" + runtime.GOARCH
	rec.Meta.GoVersion = runtime.Version()
	if out, err := exec.Command("git", "rev-parse", "--short", "HEAD").Output(); err == nil {
		rec.Meta.Commit = strings.TrimSpace(string(out))
	}
	_ = store.Pool.QueryRow(ctx, `SHOW server_version`).Scan(&rec.Meta.Postgres)
	rec.Meta.Workers, rec.Meta.LeaseTTLMS, rec.Meta.HoldTool, rec.Meta.HoldMS = workers, leaseTTL.Milliseconds(), holdTool, holdFor.Milliseconds()
	rec.Meta.Invariants.Checked = len(invariants.Rules)
	rec.Meta.Notes = []string{
		"Recorded from a real execution: 3 worker OS processes, Postgres, and the effect service as a separate process with its own database.",
		"The worker was killed with os.Process.Kill through the admin API while it was inside the payments.refund step.",
		fmt.Sprintf("Workers were started with --hold-tool %s --hold-for %s, which widens the gap between the effect being applied and the step being journaled so the kill lands inside it. Nothing else is staged.", holdTool, holdFor),
		"The scripted models were slowed to 350-900ms per call so steps take visible time.",
	}
	for _, t := range agent.Tools(nil) {
		rec.Meta.Tools = append(rec.Meta.Tools, t.Spec())
	}
	sort.Slice(rec.Meta.Tools, func(i, j int) bool { return rec.Meta.Tools[i].Name < rec.Meta.Tools[j].Name })

	global, _ := store.Events(ctx, "", 0, 0)
	add := func(id, label, blurb string) error {
		v, err := get(id)
		if err != nil {
			return err
		}
		rr := RecordedRun{Label: label, Blurb: blurb, Run: v.Run, Journal: v.Journal, Events: v.Events, Local: v.Local}
		// Worker lifecycle events are global; attach the ones that happened
		// while this run was in flight.
		for _, ev := range global {
			if ev.RunID == "" && !ev.At.Before(v.Run.CreatedAt) && v.Run.CompletedAt != nil && !ev.At.After(*v.Run.CompletedAt) {
				rr.Events = append(rr.Events, ev)
			}
		}
		sort.SliceStable(rr.Events, func(i, j int) bool {
			if !rr.Events[i].At.Equal(rr.Events[j].At) {
				return rr.Events[i].At.Before(rr.Events[j].At)
			}
			return rr.Events[i].ID < rr.Events[j].ID
		})
		own := map[string]bool{}
		for _, e := range v.Journal {
			if e.RunID == id && e.IdemKey != "" {
				own[e.IdemKey] = true
			}
		}
		for _, e := range world.Effects {
			if own[e.Key] {
				rr.Effects = append(rr.Effects, e)
			}
		}
		if rr.Local == nil {
			rr.Local = []core.LocalEffectRow{}
		}
		if rr.Effects == nil {
			rr.Effects = []effects.Record{}
		}
		rec.Runs = append(rec.Runs, rr)
		return nil
	}
	if err := add(root.ID, "Original run · careful", "A $184.00 refund request. The careful model checks policy and risk, refunds the $100.00 it is allowed to, and escalates the rest."); err != nil {
		return err
	}
	for _, f := range forks {
		if err := add(f.body.ID, f.label, f.blurb); err != nil {
			return err
		}
	}

	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(rec, "", " ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(*outDir, "recording.json"), append(data, '\n'), 0o644); err != nil {
		return err
	}
	// The same data as a script, so index.html also works from file://
	// where fetch() of a local JSON file is blocked.
	compact, _ := json.Marshal(rec)
	js := append([]byte("// Generated by `rewind record-demo`. Same content as recording.json.\nwindow.REWIND_RECORDING = "), compact...)
	js = append(js, []byte(";\n")...)
	if err := os.WriteFile(filepath.Join(*outDir, "recording.js"), js, 0o644); err != nil {
		return err
	}
	fmt.Printf("recording: wrote %s (%d runs, %d bytes); %d invariant rules checked, 0 violations\n",
		filepath.Join(*outDir, "recording.json"), len(rec.Runs), len(data), len(invariants.Rules))
	sup.StopAll()
	store.Close()
	_ = pgutil.DropDatabase(context.Background(), dsn)
	_ = pgutil.DropDatabase(context.Background(), fxDSN)
	return nil
}

func waitFor(ctx context.Context, d time.Duration, cond func() bool) error {
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) || ctx.Err() != nil {
			return errors.New("timed out")
		}
		time.Sleep(25 * time.Millisecond)
	}
	return nil
}
