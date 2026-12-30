// Package invariants checks a finished world (runs, journals, local effect
// rows, external effect records) against the properties rewind promises.
// The deterministic simulator and the real-process chaos harness both call
// Check, so the same definition of "correct" is applied to simulated and
// real executions.
package invariants

import (
	"encoding/json"
	"fmt"
	"sort"

	"github.com/kokinedo/rewind/internal/agent"
	"github.com/kokinedo/rewind/internal/core"
	"github.com/kokinedo/rewind/internal/effects"
)

// World is everything observable once activity has stopped.
type World struct {
	Runs []core.Run
	// Journals holds the lineage-resolved journal of every run, by run ID.
	Journals map[string][]core.Entry
	Local    []core.LocalEffectRow
	Effects  []effects.Record
}

// Violation is one broken invariant.
type Violation struct {
	Rule   string `json:"rule"`
	RunID  string `json:"run_id,omitempty"`
	Detail string `json:"detail"`
}

func (v Violation) String() string {
	if v.RunID != "" {
		return fmt.Sprintf("[%s] run %s: %s", v.Rule, v.RunID, v.Detail)
	}
	return fmt.Sprintf("[%s] %s", v.Rule, v.Detail)
}

// Rules lists every rule Check can report, with what it means.
var Rules = []struct{ Name, Meaning string }{
	{"run-completes", "every run reaches the completed state"},
	{"journal-contiguous", "a journal is entries 0..n-1 with no gaps and n equals the run's next_seq"},
	{"journal-ownership", "entries below the fork point belong to ancestors, entries from it on belong to the run"},
	{"fork-prefix", "a fork's inherited prefix is identical to its parent's journal up to the fork point"},
	{"journal-structure", "model and tool entries alternate correctly, each tool entry matches the action that requested it, and only the last entry finishes"},
	{"fence-monotonic", "fences never decrease along a run's own entries and never exceed the run's current fence"},
	{"idem-key-stable", "a tool entry's idempotency key is exactly the key derived from (owning run, seq)"},
	{"effect-exactly-once", "each journaled external tool step has exactly one effect record whose payload and response match the journal"},
	{"effect-no-duplicates", "no idempotency key has more than one effect record"},
	{"effect-no-orphans", "every effect record belongs to a journaled tool step"},
	{"local-exactly-once", "each journaled local tool step has exactly its rows, and no rows exist without a journal entry"},
	{"model-deterministic", "each scripted model step equals what that model derives from the journal prefix before it"},
	{"money-conserved", "the total refunded by the payments service equals the total the journals say was refunded"},
}

type checker struct {
	w   World
	out []Violation
}

func (c *checker) add(rule, run, format string, args ...any) {
	c.out = append(c.out, Violation{Rule: rule, RunID: run, Detail: fmt.Sprintf(format, args...)})
}

// Check returns every violated invariant. An empty result means the world is
// consistent.
func Check(w World) []Violation {
	c := &checker{w: w}
	runs := map[string]core.Run{}
	for _, r := range w.Runs {
		runs[r.ID] = r
	}
	effByKey := map[string][]effects.Record{}
	for _, e := range w.Effects {
		effByKey[e.Key] = append(effByKey[e.Key], e)
	}
	type lk struct {
		run string
		seq int
	}
	localBy := map[lk][]core.LocalEffectRow{}
	for _, l := range w.Local {
		localBy[lk{l.RunID, l.Seq}] = append(localBy[lk{l.RunID, l.Seq}], l)
	}
	journaledKeys := map[string]bool{}
	journaledLocal := map[lk]bool{}
	var journaledRefunds, effectRefunds int64

	sorted := append([]core.Run(nil), w.Runs...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].ID < sorted[j].ID })
	for _, r := range sorted {
		j := w.Journals[r.ID]
		if r.Status != core.StatusCompleted {
			c.add("run-completes", r.ID, "status is %s (error %q)", r.Status, r.Error)
		}
		if len(j) != r.NextSeq {
			c.add("journal-contiguous", r.ID, "journal has %d entries, next_seq is %d", len(j), r.NextSeq)
		}
		contiguous := true
		for i, e := range j {
			if e.Seq != i {
				c.add("journal-contiguous", r.ID, "entry at index %d has seq %d", i, e.Seq)
				contiguous = false
				break
			}
		}
		if !contiguous {
			continue
		}
		// Ownership and the shared prefix.
		for _, e := range j {
			if e.Seq >= r.ForkSeq && e.RunID != r.ID {
				c.add("journal-ownership", r.ID, "entry %d is owned by %s", e.Seq, e.RunID)
			}
			if e.Seq < r.ForkSeq && e.RunID == r.ID {
				c.add("journal-ownership", r.ID, "entry %d is below fork point %d but owned by the fork", e.Seq, r.ForkSeq)
			}
		}
		if r.ParentID != "" {
			pj := w.Journals[r.ParentID]
			if len(pj) < r.ForkSeq || len(j) < r.ForkSeq {
				c.add("fork-prefix", r.ID, "fork point %d but parent has %d entries and fork has %d", r.ForkSeq, len(pj), len(j))
			} else {
				for i := 0; i < r.ForkSeq; i++ {
					if !core.EntryEqual(pj[i], j[i]) {
						c.add("fork-prefix", r.ID, "entry %d differs from parent %s", i, r.ParentID)
					}
				}
			}
		}
		// Structure.
		for i, e := range j {
			last := i == len(j)-1
			switch e.Kind {
			case core.KindModel:
				if i > 0 && j[i-1].Kind == core.KindModel {
					c.add("journal-structure", r.ID, "model entry %d follows a model entry", i)
				}
				act, err := core.ActionOf(e)
				if err != nil {
					c.add("journal-structure", r.ID, "entry %d: undecodable action: %v", i, err)
					continue
				}
				if act.Finish && !last {
					c.add("journal-structure", r.ID, "finish at entry %d is not the last entry", i)
				}
				if act.Finish && last && r.Status == core.StatusCompleted && !core.JSONEqual(act.Output, r.Output) {
					c.add("journal-structure", r.ID, "run output does not match the journaled finish output")
				}
				if last && !act.Finish && r.Status == core.StatusCompleted {
					c.add("journal-structure", r.ID, "completed run does not end in a finish action")
				}
			case core.KindTool:
				if i == 0 || j[i-1].Kind != core.KindModel {
					c.add("journal-structure", r.ID, "tool entry %d does not follow a model entry", i)
					continue
				}
				act, err := core.ActionOf(j[i-1])
				if err != nil {
					continue
				}
				var req core.ToolRequestRecord
				_ = json.Unmarshal(e.Request, &req)
				if act.Tool != e.Name || req.Tool != e.Name || !core.JSONEqual(act.Args, req.Args) {
					c.add("journal-structure", r.ID, "tool entry %d (%s) does not match the requested action (%s)", i, e.Name, act.Tool)
				}
				if last && r.Status == core.StatusCompleted {
					c.add("journal-structure", r.ID, "completed run ends in a tool entry")
				}
			default:
				c.add("journal-structure", r.ID, "entry %d has unknown kind %q", i, e.Kind)
			}
		}
		// The checks below look only at entries this run owns, so a step
		// shared by several forks is counted once, under its owner.
		var lastFence int64
		for i, e := range j {
			if e.RunID != r.ID {
				continue
			}
			if e.Fence < lastFence || e.Fence < 1 || e.Fence > r.Fence {
				c.add("fence-monotonic", r.ID, "entry %d has fence %d (previous %d, run fence %d)", i, e.Fence, lastFence, r.Fence)
			}
			lastFence = e.Fence
			if e.Kind == core.KindModel && agent.IsScripted(e.Name) {
				want, err := agent.Decide(e.Name, r.Seed, r.Input, j[:i])
				if err != nil || !core.JSONEqual(core.MustJSON(want), e.Result) {
					c.add("model-deterministic", r.ID, "entry %d is not what model %s derives from entries 0..%d", i, e.Name, i-1)
				}
			}
			if e.Kind != core.KindTool {
				continue
			}
			if want := core.IdemKey(r.ID, e.Seq); e.IdemKey != want {
				c.add("idem-key-stable", r.ID, "entry %d has key %s, want %s", i, e.IdemKey, want)
			}
			var req core.ToolRequestRecord
			_ = json.Unmarshal(e.Request, &req)
			var res struct {
				OK          *bool `json:"ok"`
				AmountCents int64 `json:"amount_cents"`
			}
			_ = json.Unmarshal(e.Result, &res)
			failed := res.OK != nil && !*res.OK
			switch agent.EffectClassOf(e.Name) {
			case core.EffectExternal:
				recs := effByKey[e.IdemKey]
				if failed {
					if len(recs) != 0 {
						c.add("effect-exactly-once", r.ID, "entry %d journaled a rejected %s but %d effect(s) exist", i, e.Name, len(recs))
					}
					continue
				}
				journaledKeys[e.IdemKey] = true
				if e.Name == "payments.refund" {
					journaledRefunds += res.AmountCents
				}
				if len(recs) != 1 {
					c.add("effect-exactly-once", r.ID, "entry %d (%s, key %s) has %d effect records, want 1", i, e.Name, e.IdemKey, len(recs))
					continue
				}
				if !core.JSONEqual(recs[0].Payload, req.Args) {
					c.add("effect-exactly-once", r.ID, "entry %d: effect payload differs from journaled args", i)
				}
				if !core.JSONEqual(recs[0].Response, e.Result) {
					c.add("effect-exactly-once", r.ID, "entry %d: journaled result differs from the effect's response", i)
				}
			case core.EffectLocal:
				rows := localBy[lk{r.ID, e.Seq}]
				want := 1
				if failed {
					want = 0
				} else {
					journaledLocal[lk{r.ID, e.Seq}] = true
				}
				if len(rows) != want {
					c.add("local-exactly-once", r.ID, "entry %d (%s) has %d local rows, want %d", i, e.Name, len(rows), want)
				} else if want == 1 && !core.JSONEqual(rows[0].Data, req.Args) {
					c.add("local-exactly-once", r.ID, "entry %d: local row differs from journaled args", i)
				}
			}
		}
	}
	// World-level checks.
	keys := make([]string, 0, len(effByKey))
	for k := range effByKey {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		recs := effByKey[k]
		if len(recs) > 1 {
			c.add("effect-no-duplicates", "", "key %s (%s) was applied %d times", k, recs[0].Kind, len(recs))
		}
		if !journaledKeys[k] {
			c.add("effect-no-orphans", "", "effect %s (%s) has no journal entry", k, recs[0].Kind)
		}
		for _, rec := range recs {
			if rec.Kind == "refund" {
				var p struct {
					AmountCents int64 `json:"amount_cents"`
				}
				_ = json.Unmarshal(rec.Payload, &p)
				effectRefunds += p.AmountCents
			}
		}
	}
	lks := make([]lk, 0, len(localBy))
	for k := range localBy {
		lks = append(lks, k)
	}
	sort.Slice(lks, func(i, j int) bool {
		if lks[i].run != lks[j].run {
			return lks[i].run < lks[j].run
		}
		return lks[i].seq < lks[j].seq
	})
	for _, k := range lks {
		if !journaledLocal[k] {
			c.add("local-exactly-once", k.run, "%d local row(s) at seq %d have no journal entry", len(localBy[k]), k.seq)
		}
	}
	if journaledRefunds != effectRefunds {
		c.add("money-conserved", "", "journals record %d cents refunded, payments service applied %d", journaledRefunds, effectRefunds)
	}
	return c.out
}
