// Package e2e tests the real thing end to end: the compiled binary running
// as separate OS processes against a real Postgres.
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/kokinedo/rewind/internal/agent"
	"github.com/kokinedo/rewind/internal/api"
	"github.com/kokinedo/rewind/internal/chaos"
	"github.com/kokinedo/rewind/internal/core"
	"github.com/kokinedo/rewind/internal/effects"
	"github.com/kokinedo/rewind/internal/invariants"
	"github.com/kokinedo/rewind/internal/pgtest"
	"github.com/kokinedo/rewind/internal/store/pgstore"
	"github.com/kokinedo/rewind/internal/supervisor"
)

var binary string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "rewind-e2e")
	if err != nil {
		panic(err)
	}
	binary = filepath.Join(dir, "rewind")
	if runtime.GOOS == "windows" {
		binary += ".exe"
	}
	out, err := exec.Command("go", "build", "-o", binary, "github.com/kokinedo/rewind/cmd/rewind").CombinedOutput()
	if err != nil {
		fmt.Fprintf(os.Stderr, "build failed: %v\n%s", err, out)
		os.Exit(1)
	}
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

func waitHTTP(t *testing.T, url string) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		resp, err := http.Get(url)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not come up: %v", url, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func call(t *testing.T, method, url string, body, out any) int {
	t.Helper()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, url, rd)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if out != nil {
		if err := json.Unmarshal(data, out); err != nil {
			t.Fatalf("%s %s: %v: %s", method, url, err, data)
		}
	}
	return resp.StatusCode
}

// A worker process is killed after the payment service has applied a refund
// but before the step is journaled. Another worker process must take the run
// over, re-send the refund under the same idempotency key, get the original
// refund back, and finish. Exactly one refund may exist.
func TestKillBetweenEffectAndCommit(t *testing.T) {
	dsn, fxDSN := pgtest.NewDB(t), pgtest.NewDB(t)
	const apiAddr, fxAddr = "127.0.0.1:18101", "127.0.0.1:18111"
	apiURL, fxURL := "http://"+apiAddr, "http://"+fxAddr

	sup := &supervisor.Supervisor{Binary: binary, LogDir: t.TempDir()}
	defer sup.StopAll()
	if err := sup.Start("effectd", "effectd", "--addr", fxAddr, "--dsn", fxDSN, "--supervised"); err != nil {
		t.Fatal(err)
	}
	// The server supervises two workers. They hold every payments.refund
	// step open for 1.5s after the effect and before the commit, and a dead
	// worker is not restarted, so the takeover must come from the other one.
	if err := sup.Start("server", "server", "--addr", apiAddr, "--dsn", dsn, "--effects-url", fxURL, "--workers", "2",
		"--lease-ttl", "1s", "--heartbeat", "200ms", "--poll", "50ms", "--restart-after", "0",
		"--hold-tool", "payments.refund", "--hold-for", "1500ms"); err != nil {
		t.Fatal(err)
	}
	waitHTTP(t, fxURL+"/healthz")
	waitHTTP(t, apiURL+"/healthz")

	var run core.Run
	if code := call(t, "POST", apiURL+"/v1/runs", api.StartRequest{Model: "careful", Seed: 1, Input: core.MustJSON(agent.SampleTicket())}, &run); code != 201 {
		t.Fatalf("start: %d", code)
	}
	fx := &effects.Client{BaseURL: fxURL}
	ctx := context.Background()

	// Wait until the refund exists in the payment service while the journal
	// still ends before it: the worker is inside the window.
	var view api.RunView
	deadline := time.Now().Add(20 * time.Second)
	for {
		recs, _ := fx.List(ctx)
		call(t, "GET", apiURL+"/v1/runs/"+run.ID, nil, &view)
		if len(recs) == 1 && recs[0].Kind == "refund" && len(view.Journal) == 7 {
			break
		}
		if len(view.Journal) > 7 {
			t.Fatal("missed the window: the refund step was already journaled")
		}
		if time.Now().After(deadline) {
			t.Fatalf("never reached the refund step: %d entries, %d effects", len(view.Journal), len(recs))
		}
		time.Sleep(20 * time.Millisecond)
	}
	victim := view.Run.LeaseOwner
	var killed struct {
		Killed string   `json:"killed"`
		Runs   []string `json:"runs_in_flight"`
	}
	if code := call(t, "POST", apiURL+"/v1/admin/workers/"+victim+"/kill", nil, &killed); code != 200 {
		t.Fatalf("kill %s: %d", victim, code)
	}
	if len(killed.Runs) != 1 || killed.Runs[0] != run.ID {
		t.Fatalf("kill should report the run in flight: %+v", killed)
	}

	// The other worker finishes the run.
	deadline = time.Now().Add(30 * time.Second)
	for view.Run.Status != core.StatusCompleted {
		if time.Now().After(deadline) {
			t.Fatalf("run did not complete after the kill: %+v", view.Run)
		}
		time.Sleep(50 * time.Millisecond)
		call(t, "GET", apiURL+"/v1/runs/"+run.ID, nil, &view)
	}
	survivor := "w1"
	if victim == "w1" {
		survivor = "w2"
	}
	for _, e := range view.Journal {
		want, fence := victim, int64(1)
		if e.Seq >= 7 {
			want, fence = survivor, 2
		}
		if e.WorkerID != want || e.Fence != fence {
			t.Errorf("step %d (%s) by %s fence %d, want %s fence %d", e.Seq, e.Name, e.WorkerID, e.Fence, want, fence)
		}
	}
	// One refund, delivered twice, applied once.
	recs, _ := fx.List(ctx)
	refunds := 0
	for _, r := range recs {
		if r.Kind == "refund" {
			refunds++
			if r.Deliveries != 2 || r.Key != core.IdemKey(run.ID, 7) {
				t.Errorf("refund record: key %s, %d deliveries; want key %s delivered twice", r.Key, r.Deliveries, core.IdemKey(run.ID, 7))
			}
			if !core.JSONEqual(r.Response, view.Journal[7].Result) {
				t.Errorf("journaled refund result is not the payment service's original response")
			}
		}
	}
	if refunds != 1 {
		t.Fatalf("%d refunds in the payment service, want exactly 1", refunds)
	}
	var sawKill, sawTakeover, sawReplay bool
	for _, ev := range view.Events {
		sawKill = sawKill || (ev.Type == core.EvWorkerKilled && ev.WorkerID == victim)
		sawTakeover = sawTakeover || (ev.Type == core.EvLeaseAcquired && ev.WorkerID == survivor && ev.Fence == 2)
		sawReplay = sawReplay || (ev.Type == core.EvEffectReplayed && ev.WorkerID == survivor && ev.Seq == 7)
	}
	if !sawKill || !sawTakeover || !sawReplay {
		t.Errorf("events: kill=%v takeover=%v effect_deduplicated=%v", sawKill, sawTakeover, sawReplay)
	}

	// Fork the finished run at step 6 onto the other model, through the
	// same real stack, and check the whole world.
	var fork core.Run
	if code := call(t, "POST", apiURL+"/v1/runs/"+run.ID+"/fork", api.ForkBody{AtSeq: 6, Model: "fast"}, &fork); code != 201 {
		t.Fatalf("fork: %d", code)
	}
	var fview api.RunView
	deadline = time.Now().Add(30 * time.Second)
	for fview.Run.Status != core.StatusCompleted {
		if time.Now().After(deadline) {
			t.Fatalf("fork did not complete: %+v", fview.Run)
		}
		time.Sleep(50 * time.Millisecond)
		call(t, "GET", apiURL+"/v1/runs/"+fork.ID, nil, &fview)
	}
	store, err := pgstore.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	// Forking copied nothing: the fork owns only the rows from step 6 on.
	var own int
	_ = store.Pool.QueryRow(ctx, `SELECT count(*) FROM journal WHERE run_id = $1`, fork.ID).Scan(&own)
	if own != len(fview.Journal)-6 {
		t.Errorf("fork owns %d journal rows, want %d (its %d steps minus the 6 it shares)", own, len(fview.Journal)-6, len(fview.Journal))
	}
	world, err := chaos.Collect(ctx, store, fx)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range invariants.Check(world) {
		t.Errorf("invariant: %s", v)
	}
}

// A short real chaos run: worker processes killed at random against real
// Postgres, invariants checked at the end. The long version is `rewind chaos`.
func TestChaos(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test skipped in -short mode")
	}
	_ = pgtest.NewDB(t) // skips when Postgres is unavailable
	rep, err := chaos.Run(context.Background(), chaos.Config{
		Binary: binary, BaseDSN: pgtest.BaseDSN(), EffectsAddr: "127.0.0.1:18112",
		Runs: 60, Forks: 8, Workers: 4, Seed: 1, StallRate: 0.02, EffectFailRate: 0.05,
		Timeout: 3 * time.Minute, LogDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(rep)
	t.Logf("%s", b)
	if rep.RunsCompleted != rep.RunsSubmitted+rep.ForksCreated {
		t.Errorf("%d of %d runs completed", rep.RunsCompleted, rep.RunsSubmitted+rep.ForksCreated)
	}
	if rep.Kills == 0 {
		t.Error("no worker was killed; the test exercised nothing")
	}
	for _, v := range rep.Violations {
		t.Errorf("invariant: %s", v)
	}
}

// The negative control: with deduplication turned off in the effect
// service, the same chaos must produce visible duplicates. If it did not,
// the passing test above would prove nothing.
func TestChaosWithoutDedupeProducesDuplicates(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test skipped in -short mode")
	}
	_ = pgtest.NewDB(t)
	rep, err := chaos.Run(context.Background(), chaos.Config{
		Binary: binary, BaseDSN: pgtest.BaseDSN(), EffectsAddr: "127.0.0.1:18113",
		Runs: 80, Forks: 0, Workers: 4, Seed: 2, EffectFailRate: 0.15, NoDedupe: true,
		Timeout: 3 * time.Minute, LogDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if rep.DuplicateEffects == 0 || rep.ByRule["effect-no-duplicates"] == 0 {
		t.Fatalf("expected duplicate effects without dedupe, got %d (violations %v)", rep.DuplicateEffects, rep.ByRule)
	}
	t.Logf("without dedupe: %d duplicate effects, violations %v", rep.DuplicateEffects, rep.ByRule)
}
