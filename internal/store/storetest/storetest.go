// Package storetest is the conformance suite every core.Store must pass.
// The simulator's evidence is only worth something if the in-memory store it
// runs against behaves like the Postgres store that production uses, so both
// are held to this one suite.
package storetest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/kokinedo/rewind/internal/core"
)

// Harness supplies a fresh store and a way to let lease time pass.
type Harness struct {
	New func(t *testing.T) core.Store
	// Elapse makes d of store-clock time pass (advance a fake clock, or sleep).
	Elapse func(d time.Duration)
	// TTL is a lease duration short enough to expire via Elapse(2*TTL).
	TTL time.Duration
}

var ctx = context.Background()

func ok(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func wantErr(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("got error %v, want %v", err, target)
	}
}

func mustRun(t *testing.T, s core.Store, id string) core.Run {
	t.Helper()
	r, err := s.CreateRun(ctx, core.NewRun{ID: id, Agent: "test", Model: "careful", Seed: 7, Input: json.RawMessage(`{"b":2,"a":1}`)})
	if err != nil {
		t.Fatalf("create %s: %v", id, err)
	}
	return r
}

func model(seq int) core.Entry {
	return core.Entry{Seq: seq, Kind: core.KindModel, Name: "careful", Request: json.RawMessage(`{"model":"careful"}`),
		Result: core.MustJSON(core.Action{Tool: "orders.lookup", Args: json.RawMessage(`{"order_id":"o1"}`)})}
}

func tool(seq int) core.Entry {
	return core.Entry{Seq: seq, Kind: core.KindTool, Name: "orders.lookup", IdemKey: fmt.Sprintf("k%d", seq),
		Request: json.RawMessage(`{"tool":"orders.lookup","args":{"order_id":"o1"}}`), Result: json.RawMessage(`{"z":1,"a":[1,2]}`)}
}

func entry(seq int) core.Entry {
	if seq%2 == 0 {
		return model(seq)
	}
	return tool(seq)
}

func acquire(t *testing.T, s core.Store, worker string, ttl time.Duration) core.Lease {
	t.Helper()
	lease, err := s.Acquire(ctx, worker, ttl)
	if err != nil || lease == nil {
		t.Fatalf("acquire by %s: lease=%v err=%v", worker, lease, err)
	}
	return *lease
}

// Run executes the suite.
func Run(t *testing.T, h Harness) {
	long := time.Minute

	t.Run("CreateGetList", func(t *testing.T) {
		s := h.New(t)
		r := mustRun(t, s, "a")
		if r.Status != core.StatusPending || r.NextSeq != 0 || r.Fence != 0 || r.Seed != 7 {
			t.Fatalf("new run: %+v", r)
		}
		if !core.JSONEqual(r.Input, json.RawMessage(`{"a":1,"b":2}`)) {
			t.Fatalf("input %s", r.Input)
		}
		_, err := s.CreateRun(ctx, core.NewRun{ID: "a", Model: "careful"})
		wantErr(t, err, core.ErrConflict)
		_, err = s.CreateRun(ctx, core.NewRun{ID: "", Model: "careful"})
		wantErr(t, err, core.ErrInvalid)
		_, err = s.GetRun(ctx, "nope")
		wantErr(t, err, core.ErrNotFound)
		_, err = s.Journal(ctx, "nope")
		wantErr(t, err, core.ErrNotFound)
		mustRun(t, s, "b")
		list, err := s.ListRuns(ctx, core.ListOptions{})
		ok(t, err)
		if len(list) != 2 || list[0].ID != "b" || list[1].ID != "a" {
			t.Fatalf("list should be newest first: %+v", list)
		}
		list, err = s.ListRuns(ctx, core.ListOptions{Status: core.StatusCompleted})
		ok(t, err)
		if len(list) != 0 {
			t.Fatalf("no completed runs expected")
		}
		list, _ = s.ListRuns(ctx, core.ListOptions{Limit: 1})
		if len(list) != 1 {
			t.Fatalf("limit ignored")
		}
	})

	t.Run("AcquireLeasesEachRunOnce", func(t *testing.T) {
		s := h.New(t)
		mustRun(t, s, "a")
		mustRun(t, s, "b")
		l1 := acquire(t, s, "w1", long)
		l2 := acquire(t, s, "w2", long)
		if l1.RunID != "a" || l2.RunID != "b" || l1.Fence != 1 || l2.Fence != 1 {
			t.Fatalf("leases: %+v %+v", l1, l2)
		}
		l3, err := s.Acquire(ctx, "w3", long)
		ok(t, err)
		if l3 != nil {
			t.Fatalf("nothing should be leasable, got %+v", l3)
		}
		run, err := s.GetRun(ctx, "a")
		ok(t, err)
		if run.Status != core.StatusRunning || run.LeaseOwner != "w1" || run.Fence != 1 {
			t.Fatalf("run after acquire: %+v", run)
		}
	})

	t.Run("ExpiredLeaseIsTakenOverWithHigherFence", func(t *testing.T) {
		s := h.New(t)
		mustRun(t, s, "a")
		l1 := acquire(t, s, "w1", h.TTL)
		ok(t, s.Append(ctx, l1, entry(0), nil, nil))
		h.Elapse(2 * h.TTL)
		l2 := acquire(t, s, "w2", long)
		if l2.RunID != "a" || l2.Fence != 2 {
			t.Fatalf("takeover lease: %+v", l2)
		}
		// The zombie's writes are all rejected.
		wantErr(t, s.Append(ctx, l1, entry(1), nil, nil), core.ErrFenced)
		wantErr(t, s.Heartbeat(ctx, l1, long), core.ErrLeaseLost)
		wantErr(t, s.Fail(ctx, l1, "zombie"), core.ErrFenced)
		ok(t, s.Release(ctx, l1)) // silent no-op
		run, _ := s.GetRun(ctx, "a")
		if run.LeaseOwner != "w2" || run.Status != core.StatusRunning || run.NextSeq != 1 {
			t.Fatalf("zombie changed the run: %+v", run)
		}
		// The new owner carries on from the journal.
		ok(t, s.Append(ctx, l2, entry(1), nil, nil))
		j, _ := s.Journal(ctx, "a")
		if len(j) != 2 || j[0].WorkerID != "w1" || j[0].Fence != 1 || j[1].WorkerID != "w2" || j[1].Fence != 2 {
			t.Fatalf("journal: %+v", j)
		}
		evs, _ := s.Events(ctx, "a", 0, 0)
		var takeover, rejected int
		for _, e := range evs {
			if e.Type == core.EvLeaseAcquired && e.WorkerID == "w2" {
				var d struct {
					Takeover bool   `json:"takeover"`
					Prev     string `json:"previous_owner"`
				}
				_ = json.Unmarshal(e.Data, &d)
				if d.Takeover && d.Prev == "w1" {
					takeover++
				}
			}
			if e.Type == core.EvFencedRejected {
				rejected++
			}
		}
		if takeover != 1 || rejected != 2 {
			t.Fatalf("events: takeover=%d rejected=%d", takeover, rejected)
		}
	})

	t.Run("HeartbeatKeepsLease", func(t *testing.T) {
		s := h.New(t)
		mustRun(t, s, "a")
		l := acquire(t, s, "w1", h.TTL)
		for i := 0; i < 4; i++ {
			h.Elapse(h.TTL / 2)
			ok(t, s.Heartbeat(ctx, l, h.TTL))
		}
		if l2, _ := s.Acquire(ctx, "w2", long); l2 != nil {
			t.Fatalf("lease was heartbeated but got taken: %+v", l2)
		}
	})

	t.Run("ReleaseMakesRunLeasable", func(t *testing.T) {
		s := h.New(t)
		mustRun(t, s, "a")
		l1 := acquire(t, s, "w1", long)
		ok(t, s.Release(ctx, l1))
		l2 := acquire(t, s, "w2", long)
		if l2.Fence != 2 {
			t.Fatalf("fence after release and re-acquire: %d", l2.Fence)
		}
		wantErr(t, s.Append(ctx, l1, entry(0), nil, nil), core.ErrFenced)
	})

	t.Run("AppendIsSequencedAndAtomic", func(t *testing.T) {
		s := h.New(t)
		mustRun(t, s, "a")
		l := acquire(t, s, "w1", long)
		wantErr(t, s.Append(ctx, l, entry(1), nil, nil), core.ErrConflict) // gap
		ok(t, s.Append(ctx, l, entry(0), nil, nil))
		wantErr(t, s.Append(ctx, l, entry(0), nil, nil), core.ErrConflict) // replayed commit
		local := []core.LocalEffect{{Kind: "ledger", Data: json.RawMessage(`{"amount_cents":5}`)}, {Kind: "ticket", Data: json.RawMessage(`{"status":"x"}`)}}
		ok(t, s.Append(ctx, l, entry(1), local, nil))
		// A rejected append must leave no local rows behind.
		wantErr(t, s.Append(ctx, l, entry(5), local, nil), core.ErrConflict)
		rows, err := s.LocalEffects(ctx, "a")
		ok(t, err)
		if len(rows) != 2 || rows[0].Seq != 1 || rows[0].Idx != 0 || rows[1].Idx != 1 || rows[0].Kind != "ledger" {
			t.Fatalf("local rows: %+v", rows)
		}
		j, _ := s.Journal(ctx, "a")
		if len(j) != 2 || j[1].IdemKey != "k1" || j[1].RunID != "a" || !core.JSONEqual(j[1].Result, json.RawMessage(`{"a":[1,2],"z":1}`)) || j[1].CommittedAt.IsZero() {
			t.Fatalf("journal: %+v", j)
		}
		run, _ := s.GetRun(ctx, "a")
		if run.NextSeq != 2 {
			t.Fatalf("next_seq %d", run.NextSeq)
		}
	})

	t.Run("CompletionIsAtomicWithLastEntry", func(t *testing.T) {
		s := h.New(t)
		mustRun(t, s, "a")
		l := acquire(t, s, "w1", long)
		fin := core.Entry{Seq: 0, Kind: core.KindModel, Name: "careful", Request: json.RawMessage(`{}`), Result: core.MustJSON(core.Action{Finish: true, Output: json.RawMessage(`{"ok":true}`)})}
		ok(t, s.Append(ctx, l, fin, nil, &core.Completion{Output: json.RawMessage(`{"ok":true}`)}))
		run, _ := s.GetRun(ctx, "a")
		if run.Status != core.StatusCompleted || run.LeaseOwner != "" || run.CompletedAt == nil || !core.JSONEqual(run.Output, json.RawMessage(`{"ok":true}`)) {
			t.Fatalf("completed run: %+v", run)
		}
		// Nothing can be written to a completed run, even by its last owner.
		wantErr(t, s.Append(ctx, l, entry(1), nil, nil), core.ErrFenced)
		wantErr(t, s.Heartbeat(ctx, l, long), core.ErrLeaseLost)
		if l2, _ := s.Acquire(ctx, "w2", long); l2 != nil {
			t.Fatalf("completed run was leased: %+v", l2)
		}
	})

	t.Run("Fail", func(t *testing.T) {
		s := h.New(t)
		mustRun(t, s, "a")
		l := acquire(t, s, "w1", long)
		ok(t, s.Fail(ctx, l, "boom"))
		run, _ := s.GetRun(ctx, "a")
		if run.Status != core.StatusFailed || run.Error != "boom" || run.LeaseOwner != "" {
			t.Fatalf("failed run: %+v", run)
		}
		if l2, _ := s.Acquire(ctx, "w2", long); l2 != nil {
			t.Fatalf("failed run was leased")
		}
	})

	t.Run("ForkSharesPrefixWithoutCopying", func(t *testing.T) {
		s := h.New(t)
		mustRun(t, s, "p")
		lp := acquire(t, s, "w1", long)
		for i := 0; i < 4; i++ {
			ok(t, s.Append(ctx, lp, entry(i), nil, nil))
		}
		_, err := s.ForkRun(ctx, core.ForkRequest{NewID: "c", ParentID: "p", AtSeq: 5})
		wantErr(t, err, core.ErrInvalid)
		_, err = s.ForkRun(ctx, core.ForkRequest{NewID: "c", ParentID: "p", AtSeq: -1})
		wantErr(t, err, core.ErrInvalid)
		_, err = s.ForkRun(ctx, core.ForkRequest{NewID: "c", ParentID: "nope", AtSeq: 0})
		wantErr(t, err, core.ErrNotFound)
		_, err = s.ForkRun(ctx, core.ForkRequest{NewID: "p", ParentID: "p", AtSeq: 1})
		wantErr(t, err, core.ErrConflict)

		seed := int64(99)
		child, err := s.ForkRun(ctx, core.ForkRequest{NewID: "c", ParentID: "p", AtSeq: 2, Model: "fast", Seed: &seed, Input: json.RawMessage(`{"changed":true}`)})
		ok(t, err)
		if child.ParentID != "p" || child.ForkSeq != 2 || child.NextSeq != 2 || child.Model != "fast" || child.Seed != 99 ||
			child.Status != core.StatusPending || child.Agent != "test" || !core.JSONEqual(child.Input, json.RawMessage(`{"changed":true}`)) {
			t.Fatalf("child: %+v", child)
		}
		keep, err := s.ForkRun(ctx, core.ForkRequest{NewID: "k", ParentID: "p", AtSeq: 0})
		ok(t, err)
		if keep.Model != "careful" || keep.Seed != 7 || !core.JSONEqual(keep.Input, json.RawMessage(`{"a":1,"b":2}`)) {
			t.Fatalf("fork without overrides should inherit: %+v", keep)
		}
		pj, _ := s.Journal(ctx, "p")
		cj, _ := s.Journal(ctx, "c")
		if len(cj) != 2 || !core.EntryEqual(cj[0], pj[0]) || !core.EntryEqual(cj[1], pj[1]) || cj[0].RunID != "p" {
			t.Fatalf("child journal should be the parent's first two entries: %+v", cj)
		}
		// Parent and child now diverge. Neither sees the other's new entries.
		ok(t, s.Append(ctx, lp, entry(4), nil, nil))
		var lc core.Lease
		for {
			l := acquire(t, s, "w2", long)
			if l.RunID == "c" {
				lc = l
				break
			}
		}
		ok(t, s.Append(ctx, lc, entry(2), nil, nil))
		ok(t, s.Append(ctx, lc, entry(3), nil, nil))
		pj, _ = s.Journal(ctx, "p")
		cj, _ = s.Journal(ctx, "c")
		if len(pj) != 5 || len(cj) != 4 {
			t.Fatalf("lengths: parent %d child %d", len(pj), len(cj))
		}
		for i, e := range cj {
			want := "p"
			if i >= 2 {
				want = "c"
			}
			if e.RunID != want || e.Seq != i {
				t.Fatalf("child entry %d: owner %s seq %d", i, e.RunID, e.Seq)
			}
		}
		if pj[2].RunID != "p" || pj[2].WorkerID != "w1" || cj[2].WorkerID != "w2" {
			t.Fatalf("divergent entries mixed up")
		}
		// Fork of a fork, below, at and above the first fork point.
		for _, tc := range []struct {
			id     string
			at     int
			owners []string
		}{{"g1", 1, []string{"p"}}, {"g2", 2, []string{"p", "p"}}, {"g3", 3, []string{"p", "p", "c"}}, {"g4", 4, []string{"p", "p", "c", "c"}}} {
			_, err := s.ForkRun(ctx, core.ForkRequest{NewID: tc.id, ParentID: "c", AtSeq: tc.at})
			ok(t, err)
			gj, err := s.Journal(ctx, tc.id)
			ok(t, err)
			if len(gj) != len(tc.owners) {
				t.Fatalf("%s: journal length %d, want %d", tc.id, len(gj), len(tc.owners))
			}
			for i, e := range gj {
				if e.RunID != tc.owners[i] || !core.EntryEqual(e, cj[i]) {
					t.Fatalf("%s entry %d: owner %s, want %s", tc.id, i, e.RunID, tc.owners[i])
				}
			}
		}
		// A completed run cannot be forked after its last step.
		fin := core.Entry{Seq: 5, Kind: core.KindModel, Name: "careful", Request: json.RawMessage(`{}`), Result: core.MustJSON(core.Action{Finish: true})}
		ok(t, s.Append(ctx, lp, fin, nil, &core.Completion{}))
		_, err = s.ForkRun(ctx, core.ForkRequest{NewID: "z", ParentID: "p", AtSeq: 6})
		wantErr(t, err, core.ErrInvalid)
		_, err = s.ForkRun(ctx, core.ForkRequest{NewID: "z", ParentID: "p", AtSeq: 5})
		ok(t, err)
	})

	t.Run("EventsAreOrderedAndFiltered", func(t *testing.T) {
		s := h.New(t)
		mustRun(t, s, "a")
		mustRun(t, s, "b")
		ok(t, s.RecordEvent(ctx, core.Event{Type: core.EvWorkerKilled, WorkerID: "w9"}))
		ok(t, s.RecordEvent(ctx, core.Event{RunID: "a", Seq: 3, Type: core.EvStepStarted, WorkerID: "w1", Fence: 2, Data: json.RawMessage(`{"k":1}`)}))
		all, err := s.Events(ctx, "", 0, 0)
		ok(t, err)
		if len(all) != 4 {
			t.Fatalf("all events: %d", len(all))
		}
		for i := 1; i < len(all); i++ {
			if all[i].ID <= all[i-1].ID {
				t.Fatalf("event ids not increasing")
			}
		}
		a, _ := s.Events(ctx, "a", 0, 0)
		if len(a) != 2 || a[1].Type != core.EvStepStarted || a[1].Seq != 3 || a[1].Fence != 2 || !core.JSONEqual(a[1].Data, json.RawMessage(`{"k":1}`)) || a[1].At.IsZero() {
			t.Fatalf("run events: %+v", a)
		}
		after, _ := s.Events(ctx, "", all[1].ID, 1)
		if len(after) != 1 || after[0].ID != all[2].ID {
			t.Fatalf("cursor/limit: %+v", after)
		}
	})

	t.Run("ConcurrentAcquireNeverDoubleLeases", func(t *testing.T) {
		s := h.New(t)
		const runs, workers = 40, 16
		for i := 0; i < runs; i++ {
			mustRun(t, s, fmt.Sprintf("r%02d", i))
		}
		var mu sync.Mutex
		got := map[string]int{}
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for {
					l, err := s.Acquire(ctx, fmt.Sprintf("w%d", w), long)
					if err != nil {
						t.Errorf("acquire: %v", err)
						return
					}
					if l == nil {
						// SKIP LOCKED can report "nothing" while another
						// worker holds a row lock; check before giving up.
						mu.Lock()
						n := len(got)
						mu.Unlock()
						if n == runs {
							return
						}
						time.Sleep(time.Millisecond)
						continue
					}
					mu.Lock()
					got[l.RunID]++
					mu.Unlock()
				}
			}(w)
		}
		wg.Wait()
		if len(got) != runs {
			t.Fatalf("leased %d of %d runs", len(got), runs)
		}
		for id, n := range got {
			if n != 1 {
				t.Fatalf("run %s leased %d times", id, n)
			}
		}
	})

	t.Run("ConcurrentAppendsFromTwoLeasesCommitOnce", func(t *testing.T) {
		// Two writers race to commit the same seq: the current owner and a
		// zombie. Exactly the owner's write must land, every time.
		s := h.New(t)
		for i := 0; i < 20; i++ {
			id := fmt.Sprintf("race%02d", i)
			mustRun(t, s, id)
			var l1 core.Lease
			for {
				l1 = acquire(t, s, "zombie", h.TTL)
				if l1.RunID == id {
					break
				}
			}
			h.Elapse(2 * h.TTL)
			var l2 core.Lease
			for {
				l2 = acquire(t, s, "owner", long)
				if l2.RunID == id {
					break
				}
			}
			var wg sync.WaitGroup
			errs := make([]error, 2)
			for k, l := range []core.Lease{l1, l2} {
				wg.Add(1)
				go func(k int, l core.Lease) {
					defer wg.Done()
					errs[k] = s.Append(ctx, l, entry(0), nil, nil)
				}(k, l)
			}
			wg.Wait()
			wantErr(t, errs[0], core.ErrFenced)
			ok(t, errs[1])
			j, _ := s.Journal(ctx, id)
			if len(j) != 1 || j[0].WorkerID != "owner" {
				t.Fatalf("journal after race: %+v", j)
			}
			// Finish it so it stops being leasable in later iterations.
			ok(t, s.Fail(ctx, l2, "done"))
		}
	})
}
