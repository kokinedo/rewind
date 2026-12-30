package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/kokinedo/rewind/internal/agent"
	"github.com/kokinedo/rewind/internal/core"
	"github.com/kokinedo/rewind/internal/effects"
	"github.com/kokinedo/rewind/internal/engine"
	"github.com/kokinedo/rewind/internal/invariants"
	"github.com/kokinedo/rewind/internal/store/memstore"
)

var ctx = context.Background()

// world is an engine wired to in-memory dependencies, with every model and
// tool invocation recorded.
type world struct {
	t     *testing.T
	store *memstore.Store
	fx    *effects.MemStorage
	svc   *effects.Service

	mu    sync.Mutex
	calls []string // "model@3", "payments.refund@5"
	// crashAt makes the tool or model at this seq panic once, like a worker
	// dying mid-step. -1 disables.
	crashAt int
	// crashAfterEffect makes the crash happen after the tool ran (so the
	// external effect is applied) but before the journal commit.
	crashAfterEffect bool
	// loseResponses drops the first n effect responses after applying.
	loseResponses int
}

type crash struct{}

func newWorld(t *testing.T) *world {
	w := &world{t: t, store: memstore.New(nil), fx: effects.NewMemStorage(nil), crashAt: -1}
	w.svc = &effects.Service{Storage: w.fx, Dedupe: true}
	return w
}

func (w *world) record(what string, seq int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls = append(w.calls, fmt.Sprintf("%s@%d", what, seq))
}

func (w *world) shouldCrash(seq int) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.crashAt == seq {
		w.crashAt = -1
		return true
	}
	return false
}

type recModel struct {
	w *world
	m core.Model
}

func (m recModel) Name() string { return m.m.Name() }
func (m recModel) Next(ctx context.Context, req core.ModelRequest) (core.Action, error) {
	seq := len(req.History)
	m.w.record("model", seq)
	if m.w.shouldCrash(seq) {
		panic(crash{})
	}
	return m.m.Next(ctx, req)
}

type recTool struct {
	w *world
	t core.Tool
}

func (t recTool) Spec() core.ToolSpec { return t.t.Spec() }
func (t recTool) Execute(ctx context.Context, call core.ToolCall) (core.ToolResult, error) {
	t.w.record(t.t.Spec().Name, call.Seq)
	if !t.w.crashAfterEffect && t.w.shouldCrash(call.Seq) {
		panic(crash{})
	}
	res, err := t.t.Execute(ctx, call)
	if t.w.crashAfterEffect && t.w.shouldCrash(call.Seq) {
		panic(crash{})
	}
	return res, err
}

type flakyFx struct{ w *world }

func (f flakyFx) Do(ctx context.Context, kind, key string, payload json.RawMessage) (json.RawMessage, error) {
	resp, err := effects.InProcess{Svc: f.w.svc}.Do(ctx, kind, key, payload)
	f.w.mu.Lock()
	lose := f.w.loseResponses > 0
	if lose {
		f.w.loseResponses--
	}
	f.w.mu.Unlock()
	if lose {
		return nil, errors.New("response lost")
	}
	return resp, err
}

func (w *world) engine() *engine.Engine {
	models := map[string]core.Model{}
	for name, m := range agent.Models(nil, nil) {
		models[name] = recModel{w, m}
	}
	tools := map[string]core.Tool{}
	for name, t := range agent.Tools(flakyFx{w}) {
		tools[name] = recTool{w, t}
	}
	cfg := engine.DefaultConfig()
	cfg.RetryBackoff = time.Millisecond
	cfg.PollEvery = time.Millisecond
	return &engine.Engine{Store: w.store, Models: models, Tools: tools, Clock: engine.RealClock{}, Spawn: engine.GoSpawner{}, Cfg: cfg}
}

var ticket = core.MustJSON(agent.Ticket{Ticket: "T-1", Customer: "cus_ada", OrderID: "ord_1", Reason: "arrived damaged", RequestedCents: 18400})

func (w *world) create(id, model string) {
	w.t.Helper()
	if _, err := w.store.CreateRun(ctx, core.NewRun{ID: id, Agent: "refund", Model: model, Seed: 1, Input: ticket}); err != nil {
		w.t.Fatal(err)
	}
}

// drive leases and executes one run as the given worker. A crash panic is
// swallowed and reported, leaving the lease dangling like a dead process.
func (w *world) drive(worker string) (crashed bool, err error) {
	w.t.Helper()
	l, aerr := w.store.Acquire(ctx, worker, time.Minute)
	if aerr != nil || l == nil {
		w.t.Fatalf("acquire: %v %v", l, aerr)
	}
	return w.execute(*l)
}

func (w *world) execute(l core.Lease) (crashed bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			if _, ok := r.(crash); !ok {
				panic(r)
			}
			crashed = true
		}
	}()
	return false, w.engine().Execute(ctx, l)
}

// check runs the shared invariant checker over the whole world.
func (w *world) check() {
	w.t.Helper()
	runs, _ := w.store.ListRuns(ctx, core.ListOptions{})
	world := invariants.World{Runs: runs, Journals: map[string][]core.Entry{}}
	for _, r := range runs {
		world.Journals[r.ID], _ = w.store.Journal(ctx, r.ID)
	}
	world.Local, _ = w.store.LocalEffects(ctx, "")
	world.Effects, _ = w.fx.List(ctx)
	for _, v := range invariants.Check(world) {
		w.t.Errorf("invariant: %s", v)
	}
}

func output(t *testing.T, w *world, id string) map[string]any {
	t.Helper()
	r, err := w.store.GetRun(ctx, id)
	if err != nil || r.Status != core.StatusCompleted {
		t.Fatalf("run %s: %+v %v", id, r, err)
	}
	var out map[string]any
	_ = json.Unmarshal(r.Output, &out)
	return out
}

func TestRunCompletesAndModelsDiffer(t *testing.T) {
	w := newWorld(t)
	w.create("careful-run", "careful")
	w.create("fast-run", "fast")
	for i := 0; i < 2; i++ {
		if crashed, err := w.drive("w1"); crashed || err != nil {
			t.Fatalf("drive: crashed=%v err=%v", crashed, err)
		}
	}
	c, f := output(t, w, "careful-run"), output(t, w, "fast-run")
	// Same ticket, different judgement: careful caps the refund at the
	// auto-approve limit and escalates the rest; fast refunds it all.
	if c["refunded_cents"].(float64) != 10000 || c["decision"] != "escalated" || c["risk_checked"] != true {
		t.Errorf("careful output: %v", c)
	}
	if f["refunded_cents"].(float64) != 18400 || f["decision"] != "resolved" || f["risk_checked"] != false {
		t.Errorf("fast output: %v", f)
	}
	cj, _ := w.store.Journal(ctx, "careful-run")
	fj, _ := w.store.Journal(ctx, "fast-run")
	if len(cj) != 15 || len(fj) != 9 {
		t.Errorf("journal lengths: careful %d, fast %d", len(cj), len(fj))
	}
	w.check()
}

// A worker dies at every possible step in turn. Another worker resumes and
// must (a) finish with the same journal as an uninterrupted run and (b) not
// execute any step that was already journaled.
func TestResumeAfterCrashAtEveryStep(t *testing.T) {
	ref := newWorld(t)
	ref.create("ref", "careful")
	ref.drive("w1")
	refJ, _ := ref.store.Journal(ctx, "ref")

	for crashSeq := 0; crashSeq < len(refJ); crashSeq++ {
		for _, afterEffect := range []bool{false, true} {
			if afterEffect && refJ[crashSeq].Kind != core.KindTool {
				continue
			}
			t.Run(fmt.Sprintf("seq%d/afterEffect=%v", crashSeq, afterEffect), func(t *testing.T) {
				w := newWorld(t)
				w.create("ref", "careful")
				w.crashAt, w.crashAfterEffect = crashSeq, afterEffect
				crashed, _ := w.drive("w1")
				if !crashed {
					t.Fatal("worker did not crash")
				}
				before := len(w.calls)
				run, _ := w.store.GetRun(ctx, "ref")
				if run.NextSeq != crashSeq || run.LeaseOwner != "w1" {
					t.Fatalf("after crash: next_seq %d owner %q", run.NextSeq, run.LeaseOwner)
				}
				// w1 is dead and its lease dangles. Simulate expiry by
				// handing the run to w2 through a forced takeover.
				w.store.ExpireLeases()
				if crashed, err := w.drive("w2"); crashed || err != nil {
					t.Fatalf("resume: crashed=%v err=%v", crashed, err)
				}
				for _, c := range w.calls[before:] {
					var name string
					var seq int
					fmt.Sscanf(replaceAt(c), "%s %d", &name, &seq)
					if seq < crashSeq {
						t.Errorf("resumed worker re-executed journaled step: %s", c)
					}
				}
				j, _ := w.store.Journal(ctx, "ref")
				if len(j) != len(refJ) {
					t.Fatalf("journal length %d, want %d", len(j), len(refJ))
				}
				for i := range j {
					a, b := j[i], refJ[i]
					if a.Kind != b.Kind || a.Name != b.Name || !core.JSONEqual(a.Request, b.Request) || !core.JSONEqual(a.Result, b.Result) || a.IdemKey != b.IdemKey {
						t.Errorf("entry %d differs from the uninterrupted run", i)
					}
					wantWorker, wantFence := "w1", int64(1)
					if i >= crashSeq {
						wantWorker, wantFence = "w2", 2
					}
					if a.WorkerID != wantWorker || a.Fence != wantFence {
						t.Errorf("entry %d by %s fence %d, want %s fence %d", i, a.WorkerID, a.Fence, wantWorker, wantFence)
					}
				}
				// A crash after an external effect means the effect was
				// delivered twice and applied once.
				recs, _ := w.fx.List(ctx)
				for _, r := range recs {
					wantDeliveries := 1
					if afterEffect && r.Key == core.IdemKey("ref", crashSeq) {
						wantDeliveries = 2
					}
					if r.Deliveries != wantDeliveries {
						t.Errorf("effect %s (%s): %d deliveries, want %d", r.Key, r.Kind, r.Deliveries, wantDeliveries)
					}
				}
				w.check()
			})
		}
	}
}

func replaceAt(s string) string {
	b := []byte(s)
	for i := range b {
		if b[i] == '@' {
			b[i] = ' '
		}
	}
	return string(b)
}

func TestLostEffectResponsesAreRetriedWithTheSameKey(t *testing.T) {
	w := newWorld(t)
	w.create("r", "fast")
	w.loseResponses = 3
	if crashed, err := w.drive("w1"); crashed || err != nil {
		t.Fatalf("drive: %v %v", crashed, err)
	}
	recs, _ := w.fx.List(ctx)
	if len(recs) != 2 {
		t.Fatalf("want 2 effects (refund, email), got %d", len(recs))
	}
	if recs[0].Kind != "refund" || recs[0].Deliveries != 4 {
		t.Errorf("refund should have been delivered 4 times and applied once: %+v", recs[0])
	}
	w.check()
}

func TestZombieCannotCommit(t *testing.T) {
	w := newWorld(t)
	w.create("r", "careful")
	zombie, _ := w.store.Acquire(ctx, "w1", time.Minute)
	w.store.ExpireLeases()
	if crashed, err := w.drive("w2"); crashed || err != nil {
		t.Fatalf("drive: %v %v", crashed, err)
	}
	before, _ := w.store.Journal(ctx, "r")
	// The zombie wakes up believing it still owns the run.
	_, err := w.execute(*zombie)
	if !errors.Is(err, core.ErrFenced) {
		t.Fatalf("zombie execute: %v, want ErrFenced", err)
	}
	after, _ := w.store.Journal(ctx, "r")
	if len(after) != len(before) {
		t.Fatalf("zombie changed the journal")
	}
	w.check()
}

func TestForkReplaysPrefixFromJournalAndDiverges(t *testing.T) {
	w := newWorld(t)
	w.create("parent", "careful")
	w.drive("w1")
	parentJ, _ := w.store.Journal(ctx, "parent")
	effectsBefore, _ := w.fx.List(ctx)

	// Fork after the risk check (6 entries) onto the fast model.
	const at = 6
	if _, err := w.store.ForkRun(ctx, core.ForkRequest{NewID: "fork-fast", ParentID: "parent", AtSeq: at, Model: "fast"}); err != nil {
		t.Fatal(err)
	}
	// And at the same point, same model, with an operator override.
	var tk agent.Ticket
	_ = json.Unmarshal(ticket, &tk)
	tk.OperatorOverride = "approve_full"
	if _, err := w.store.ForkRun(ctx, core.ForkRequest{NewID: "fork-override", ParentID: "parent", AtSeq: at, Input: core.MustJSON(tk)}); err != nil {
		t.Fatal(err)
	}
	mark := len(w.calls)
	w.drive("w2")
	w.drive("w2")
	for _, c := range w.calls[mark:] {
		var name string
		var seq int
		fmt.Sscanf(replaceAt(c), "%s %d", &name, &seq)
		if seq < at {
			t.Errorf("fork re-executed a recorded step: %s", c)
		}
	}
	// The parent is untouched.
	parentAfter, _ := w.store.Journal(ctx, "parent")
	if len(parentAfter) != len(parentJ) {
		t.Fatal("parent journal changed")
	}
	for i := range parentJ {
		if !core.EntryEqual(parentJ[i], parentAfter[i]) {
			t.Fatalf("parent entry %d changed", i)
		}
	}
	p, f, o := output(t, w, "parent"), output(t, w, "fork-fast"), output(t, w, "fork-override")
	if p["refunded_cents"].(float64) != 10000 || f["refunded_cents"].(float64) != 18400 || o["refunded_cents"].(float64) != 18400 {
		t.Errorf("refunds: parent %v fast %v override %v", p["refunded_cents"], f["refunded_cents"], o["refunded_cents"])
	}
	if f["model"] != "fast" || o["model"] != "careful" || o["decision"] != "resolved" || f["risk_checked"] != true {
		t.Errorf("fork outputs: fast %v override %v", f, o)
	}
	// Forks produce new effects under their own keys; the parent's effects
	// are neither repeated nor removed.
	recs, _ := w.fx.List(ctx)
	if len(recs) != len(effectsBefore)+4 {
		t.Errorf("effects: %d before, %d after, want +4 (a refund and an email per fork)", len(effectsBefore), len(recs))
	}
	for _, r := range recs {
		if r.Deliveries != 1 {
			t.Errorf("effect %s delivered %d times", r.Key, r.Deliveries)
		}
	}
	w.check()
}

func TestUnknownModelFailsRun(t *testing.T) {
	w := newWorld(t)
	w.create("r", "gpt-nonexistent")
	if _, err := w.drive("w1"); err != nil {
		t.Fatal(err)
	}
	r, _ := w.store.GetRun(ctx, "r")
	if r.Status != core.StatusFailed || r.Error == "" {
		t.Fatalf("run: %+v", r)
	}
}

type loopModel struct{}

func (loopModel) Name() string { return "loop" }
func (loopModel) Next(context.Context, core.ModelRequest) (core.Action, error) {
	return core.Action{Tool: "risk.score", Args: json.RawMessage(`{"customer":"c"}`)}, nil
}

type badModel struct{}

func (badModel) Name() string { return "bad" }
func (badModel) Next(context.Context, core.ModelRequest) (core.Action, error) {
	return core.Action{Tool: "no.such.tool"}, nil
}

func TestStepLimitAndInvalidActionsFailRun(t *testing.T) {
	w := newWorld(t)
	e := w.engine()
	e.Models["loop"], e.Models["bad"] = loopModel{}, badModel{}
	e.Cfg.MaxSteps = 10
	for _, m := range []string{"loop", "bad"} {
		w.create(m, m)
		l, _ := w.store.Acquire(ctx, "w1", time.Minute)
		if err := e.Execute(ctx, *l); err != nil {
			t.Fatal(err)
		}
		r, _ := w.store.GetRun(ctx, m)
		if r.Status != core.StatusFailed {
			t.Fatalf("%s: %+v", m, r)
		}
	}
	if r, _ := w.store.GetRun(ctx, "loop"); r.NextSeq != 10 {
		t.Errorf("loop run stopped at %d entries, want 10", r.NextSeq)
	}
}

type slowModel struct{ d time.Duration }

func (slowModel) Name() string { return "slow" }
func (m slowModel) Next(ctx context.Context, req core.ModelRequest) (core.Action, error) {
	time.Sleep(m.d)
	return core.Action{Finish: true, Output: json.RawMessage(`{"ok":true}`)}, nil
}

// A step that takes several lease lifetimes must keep its lease through
// heartbeats, and nobody else may take the run meanwhile.
func TestHeartbeatHoldsLeaseThroughSlowStep(t *testing.T) {
	w := newWorld(t)
	e := w.engine()
	e.Models["slow"] = slowModel{600 * time.Millisecond}
	e.Cfg.LeaseTTL, e.Cfg.HeartbeatEvery = 150*time.Millisecond, 30*time.Millisecond
	w.create("r", "slow")
	l, _ := w.store.Acquire(ctx, "w1", e.Cfg.LeaseTTL)
	done := make(chan error, 1)
	go func() { done <- e.Execute(ctx, *l) }()
	stolen := 0
	for {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("execute: %v", err)
			}
			if stolen > 0 {
				t.Fatalf("lease was taken %d times during a heartbeated step", stolen)
			}
			if r, _ := w.store.GetRun(ctx, "r"); r.Status != core.StatusCompleted || r.Fence != 1 {
				t.Fatalf("run: %+v", r)
			}
			return
		default:
			if l2, _ := w.store.Acquire(ctx, "thief", time.Minute); l2 != nil {
				stolen++
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// Without heartbeats the same slow step loses its lease, and the fence stops
// the original worker from committing.
func TestLeaseExpiryDuringSlowStepIsFenced(t *testing.T) {
	w := newWorld(t)
	e := w.engine()
	e.Models["slow"] = slowModel{300 * time.Millisecond}
	e.Cfg.LeaseTTL, e.Cfg.HeartbeatEvery = 50*time.Millisecond, time.Hour
	w.create("r", "slow")
	l, _ := w.store.Acquire(ctx, "w1", e.Cfg.LeaseTTL)
	done := make(chan error, 1)
	go func() { done <- e.Execute(ctx, *l) }()
	time.Sleep(120 * time.Millisecond)
	l2, _ := w.store.Acquire(ctx, "w2", time.Minute)
	if l2 == nil || l2.Fence != 2 {
		t.Fatalf("takeover: %+v", l2)
	}
	if err := <-done; !errors.Is(err, core.ErrFenced) {
		t.Fatalf("original worker: %v, want ErrFenced", err)
	}
	if r, _ := w.store.GetRun(ctx, "r"); r.NextSeq != 0 || r.LeaseOwner != "w2" {
		t.Fatalf("run: %+v", r)
	}
}

func TestWorkerLoopDrainsRuns(t *testing.T) {
	w := newWorld(t)
	for i := 0; i < 12; i++ {
		m := "careful"
		if i%2 == 0 {
			m = "fast"
		}
		w.create(fmt.Sprintf("r%02d", i), m)
	}
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	for i := 0; i < 3; i++ {
		go w.engine().RunWorker(wctx, fmt.Sprintf("w%d", i))
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		done, _ := w.store.ListRuns(ctx, core.ListOptions{Status: core.StatusCompleted})
		if len(done) == 12 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d of 12 runs completed", len(done))
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	w.check()
}
