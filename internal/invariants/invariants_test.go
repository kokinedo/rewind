package invariants_test

import (
	"context"
	"encoding/json"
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

// healthy builds a real, consistent world: a careful run and a fast fork of
// it, executed by the real engine.
func healthy(t *testing.T) invariants.World {
	t.Helper()
	store := memstore.New(nil)
	fx := effects.NewMemStorage(nil)
	svc := &effects.Service{Storage: fx, Dedupe: true}
	eng := &engine.Engine{Store: store, Models: agent.Models(nil, nil), Tools: agent.Tools(effects.InProcess{Svc: svc}),
		Clock: engine.RealClock{}, Spawn: engine.GoSpawner{}, Cfg: engine.DefaultConfig()}
	if _, err := store.CreateRun(ctx, core.NewRun{ID: "p", Agent: "refund", Model: "careful", Seed: 1, Input: core.MustJSON(agent.SampleTicket())}); err != nil {
		t.Fatal(err)
	}
	drive := func() {
		l, err := store.Acquire(ctx, "w1", time.Minute)
		if err != nil || l == nil {
			t.Fatalf("acquire: %v %v", l, err)
		}
		if err := eng.Execute(ctx, *l); err != nil {
			t.Fatal(err)
		}
	}
	drive()
	if _, err := store.ForkRun(ctx, core.ForkRequest{NewID: "c", ParentID: "p", AtSeq: 6, Model: "fast"}); err != nil {
		t.Fatal(err)
	}
	drive()
	runs, _ := store.ListRuns(ctx, core.ListOptions{})
	w := invariants.World{Runs: runs, Journals: map[string][]core.Entry{}}
	for _, r := range runs {
		w.Journals[r.ID], _ = store.Journal(ctx, r.ID)
	}
	w.Local, _ = store.LocalEffects(ctx, "")
	w.Effects, _ = fx.List(ctx)
	return w
}

func rules(vs []invariants.Violation) map[string]bool {
	m := map[string]bool{}
	for _, v := range vs {
		m[v.Rule] = true
	}
	return m
}

func TestHealthyWorldHasNoViolations(t *testing.T) {
	if vs := invariants.Check(healthy(t)); len(vs) != 0 {
		t.Fatalf("violations in a healthy world: %v", vs)
	}
}

// Each case corrupts a healthy world in one specific way. The checker must
// report the rule that the corruption breaks. This is the test of the
// checker itself: a rule that cannot fire protects nothing.
func TestEachRuleFires(t *testing.T) {
	find := func(w invariants.World, run, tool string) *core.Entry {
		j := w.Journals[run]
		for i := range j {
			if j[i].Name == tool && j[i].RunID == run {
				return &j[i]
			}
		}
		t.Fatalf("no %s entry in %s", tool, run)
		return nil
	}
	runIdx := func(w invariants.World, id string) int {
		for i, r := range w.Runs {
			if r.ID == id {
				return i
			}
		}
		t.Fatalf("no run %s", id)
		return -1
	}
	cases := []struct {
		name    string
		rule    string
		corrupt func(w *invariants.World)
	}{
		{"run left unfinished", "run-completes", func(w *invariants.World) { w.Runs[runIdx(*w, "p")].Status = core.StatusRunning }},
		{"journal entry missing", "journal-contiguous", func(w *invariants.World) { w.Journals["p"] = append(w.Journals["p"][:3:3], w.Journals["p"][4:]...) }},
		{"next_seq disagrees with journal", "journal-contiguous", func(w *invariants.World) { w.Runs[runIdx(*w, "p")].NextSeq++ }},
		{"fork owns an entry below its fork point", "journal-ownership", func(w *invariants.World) { w.Journals["c"][2].RunID = "c" }},
		{"fork prefix differs from parent", "fork-prefix", func(w *invariants.World) { w.Journals["c"][1].Result = json.RawMessage(`{"tampered":true}`) }},
		{"tool executed that no model asked for", "journal-structure", func(w *invariants.World) { find(*w, "p", "risk.score").Name = "email.send" }},
		{"fence goes backwards", "fence-monotonic", func(w *invariants.World) { w.Journals["p"][8].Fence = 0 }},
		{"entry written under a fence the run never reached", "fence-monotonic", func(w *invariants.World) { w.Journals["p"][8].Fence = 99 }},
		{"idempotency key not derived from (run, seq)", "idem-key-stable", func(w *invariants.World) { find(*w, "p", "payments.refund").IdemKey = "rw_other" }},
		{"external effect missing", "effect-exactly-once", func(w *invariants.World) { w.Effects = w.Effects[1:] }},
		{"external effect applied twice", "effect-no-duplicates", func(w *invariants.World) { w.Effects = append(w.Effects, w.Effects[0]) }},
		{"effect nobody journaled", "effect-no-orphans", func(w *invariants.World) {
			w.Effects = append(w.Effects, effects.Record{Key: "rw_ghost", Kind: "email", Payload: json.RawMessage(`{}`), Response: json.RawMessage(`{}`)})
		}},
		{"journaled result differs from the effect's response", "effect-exactly-once", func(w *invariants.World) { w.Effects[0].Response = json.RawMessage(`{"refund_id":"re_other"}`) }},
		{"local effect row missing", "local-exactly-once", func(w *invariants.World) { w.Local = w.Local[1:] }},
		{"local effect row duplicated", "local-exactly-once", func(w *invariants.World) { w.Local = append(w.Local, w.Local[0]) }},
		{"local effect row without a journal entry", "local-exactly-once", func(w *invariants.World) {
			w.Local = append(w.Local, core.LocalEffectRow{RunID: "p", Seq: 40, Kind: "ledger", Data: json.RawMessage(`{}`)})
		}},
		{"model step that the model would not have produced", "model-deterministic", func(w *invariants.World) {
			e := &w.Journals["p"][0]
			e.Result = core.MustJSON(core.Action{Thought: "skip the lookup", Tool: "orders.lookup", Args: json.RawMessage(`{"order_id":"ord_1977","customer":"cus_ada"}`)})
		}},
		{"refund amount in the service differs from the journal", "money-conserved", func(w *invariants.World) {
			for i := range w.Effects {
				if w.Effects[i].Kind == "refund" {
					w.Effects[i].Payload = json.RawMessage(`{"order_id":"ord_1977","customer":"cus_ada","amount_cents":1,"reason":"arrived damaged"}`)
					return
				}
			}
		}},
	}
	covered := map[string]bool{}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := healthy(t)
			tc.corrupt(&w)
			got := rules(invariants.Check(w))
			if !got[tc.rule] {
				t.Fatalf("want rule %q to fire, got %v", tc.rule, got)
			}
		})
		covered[tc.rule] = true
	}
	for _, r := range invariants.Rules {
		if !covered[r.Name] {
			t.Errorf("rule %q has no test that makes it fire", r.Name)
		}
	}
}
