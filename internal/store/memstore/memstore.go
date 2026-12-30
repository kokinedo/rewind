// Package memstore is an in-memory core.Store. It exists so the deterministic
// simulator can run the real engine against storage it fully controls. It
// must behave exactly like pgstore; internal/store/storetest holds both to
// the same conformance suite.
package memstore

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/kokinedo/rewind/internal/core"
)

// Store is a mutex-guarded in-memory store. All ordering is deterministic.
type Store struct {
	mu      sync.Mutex
	now     func() time.Time
	runs    map[string]*core.Run
	order   []string // run IDs in creation order
	journal map[string][]core.Entry
	local   []core.LocalEffectRow
	events  []core.Event
	nextEv  int64

	// UnsafeSkipFenceCheck disables fencing. It exists only so the simulator
	// can prove that its invariant checks notice when fencing is broken.
	UnsafeSkipFenceCheck bool
}

// New returns an empty store that reads time from now.
func New(now func() time.Time) *Store {
	if now == nil {
		now = time.Now
	}
	return &Store{now: now, runs: map[string]*core.Run{}, journal: map[string][]core.Entry{}}
}

func cloneRaw(b json.RawMessage) json.RawMessage {
	if b == nil {
		return nil
	}
	return append(json.RawMessage(nil), b...)
}

func (s *Store) event(runID string, seq int, typ, worker string, fence int64, data any) {
	s.nextEv++
	var raw json.RawMessage
	if data != nil {
		raw = core.MustJSON(data)
	}
	s.events = append(s.events, core.Event{ID: s.nextEv, RunID: runID, Seq: seq, Type: typ, WorkerID: worker, Fence: fence, Data: raw, At: s.now()})
}

func (s *Store) CreateRun(_ context.Context, nr core.NewRun) (core.Run, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if nr.ID == "" || nr.Model == "" {
		return core.Run{}, fmt.Errorf("%w: id and model are required", core.ErrInvalid)
	}
	if _, ok := s.runs[nr.ID]; ok {
		return core.Run{}, fmt.Errorf("%w: run %s exists", core.ErrConflict, nr.ID)
	}
	now := s.now()
	r := &core.Run{ID: nr.ID, Agent: nr.Agent, Model: nr.Model, Seed: nr.Seed, Input: cloneRaw(nr.Input),
		Status: core.StatusPending, CreatedAt: now, UpdatedAt: now}
	s.runs[r.ID] = r
	s.order = append(s.order, r.ID)
	s.event(r.ID, 0, core.EvRunCreated, "", 0, map[string]any{"model": r.Model})
	return *r, nil
}

func (s *Store) ForkRun(_ context.Context, fr core.ForkRequest) (core.Run, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.runs[fr.ParentID]
	if !ok {
		return core.Run{}, fmt.Errorf("%w: parent %s", core.ErrNotFound, fr.ParentID)
	}
	if fr.NewID == "" {
		return core.Run{}, fmt.Errorf("%w: new id is required", core.ErrInvalid)
	}
	if _, ok := s.runs[fr.NewID]; ok {
		return core.Run{}, fmt.Errorf("%w: run %s exists", core.ErrConflict, fr.NewID)
	}
	if err := core.ValidateFork(*p, fr.AtSeq); err != nil {
		return core.Run{}, err
	}
	now := s.now()
	c := &core.Run{ID: fr.NewID, Agent: p.Agent, Model: p.Model, Seed: p.Seed, Input: cloneRaw(p.Input),
		Status: core.StatusPending, ParentID: p.ID, ForkSeq: fr.AtSeq, NextSeq: fr.AtSeq, CreatedAt: now, UpdatedAt: now}
	if fr.Model != "" {
		c.Model = fr.Model
	}
	if fr.Seed != nil {
		c.Seed = *fr.Seed
	}
	if fr.Input != nil {
		c.Input = cloneRaw(fr.Input)
	}
	s.runs[c.ID] = c
	s.order = append(s.order, c.ID)
	s.event(c.ID, fr.AtSeq, core.EvRunForked, "", 0, map[string]any{"parent_id": p.ID, "at_seq": fr.AtSeq, "model": c.Model})
	return *c, nil
}

func (s *Store) GetRun(_ context.Context, id string) (core.Run, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[id]
	if !ok {
		return core.Run{}, fmt.Errorf("%w: run %s", core.ErrNotFound, id)
	}
	return *r, nil
}

func (s *Store) ListRuns(_ context.Context, opt core.ListOptions) ([]core.Run, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []core.Run
	for i := len(s.order) - 1; i >= 0; i-- { // newest first, like pgstore
		r := s.runs[s.order[i]]
		if opt.Status != "" && r.Status != opt.Status {
			continue
		}
		out = append(out, *r)
		if opt.Limit > 0 && len(out) >= opt.Limit {
			break
		}
	}
	return out, nil
}

func (s *Store) Journal(_ context.Context, runID string) ([]core.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.journalLocked(runID)
}

// journalLocked resolves the lineage: walk from the run up to the root,
// taking from each ancestor only the entries below the fork point that leads
// towards the run.
func (s *Store) journalLocked(runID string) ([]core.Entry, error) {
	r, ok := s.runs[runID]
	if !ok {
		return nil, fmt.Errorf("%w: run %s", core.ErrNotFound, runID)
	}
	var out []core.Entry
	upto := int(^uint(0) >> 1)
	for cur := r; cur != nil; {
		for _, e := range s.journal[cur.ID] {
			if e.Seq < upto {
				out = append(out, e)
			}
		}
		if cur.ForkSeq < upto {
			upto = cur.ForkSeq
		}
		if cur.ParentID == "" {
			break
		}
		cur = s.runs[cur.ParentID]
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Seq < out[j].Seq })
	return out, nil
}

func (s *Store) Events(_ context.Context, runID string, afterID int64, limit int) ([]core.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []core.Event
	for _, e := range s.events {
		if e.ID <= afterID || (runID != "" && e.RunID != runID) {
			continue
		}
		out = append(out, e)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (s *Store) LocalEffects(_ context.Context, runID string) ([]core.LocalEffectRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []core.LocalEffectRow
	for _, r := range s.local {
		if runID == "" || r.RunID == runID {
			out = append(out, r)
		}
	}
	return out, nil
}

func (s *Store) Acquire(_ context.Context, workerID string, ttl time.Duration) (*core.Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	for _, id := range s.order {
		r := s.runs[id]
		if r.Status.Terminal() {
			continue
		}
		if r.LeaseOwner != "" && r.LeaseExpiresAt.After(now) {
			continue
		}
		prev := r.LeaseOwner
		r.Fence++
		r.LeaseOwner = workerID
		r.LeaseExpiresAt = now.Add(ttl)
		r.Status = core.StatusRunning
		r.UpdatedAt = now
		s.event(r.ID, r.NextSeq, core.EvLeaseAcquired, workerID, r.Fence, map[string]any{"previous_owner": prev, "takeover": prev != ""})
		return &core.Lease{RunID: r.ID, WorkerID: workerID, Fence: r.Fence, ExpiresAt: r.LeaseExpiresAt}, nil
	}
	return nil, nil
}

func (s *Store) holds(r *core.Run, l core.Lease) bool {
	if s.UnsafeSkipFenceCheck {
		return !r.Status.Terminal()
	}
	return !r.Status.Terminal() && r.Fence == l.Fence && r.LeaseOwner == l.WorkerID
}

func (s *Store) Heartbeat(_ context.Context, l core.Lease, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[l.RunID]
	if !ok || r.Status.Terminal() || r.Fence != l.Fence || r.LeaseOwner != l.WorkerID {
		return core.ErrLeaseLost
	}
	r.LeaseExpiresAt = s.now().Add(ttl)
	return nil
}

func (s *Store) Release(_ context.Context, l core.Lease) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[l.RunID]
	if !ok || r.Status.Terminal() || r.Fence != l.Fence || r.LeaseOwner != l.WorkerID {
		return nil
	}
	r.LeaseOwner = ""
	r.LeaseExpiresAt = time.Time{}
	s.event(r.ID, r.NextSeq, core.EvLeaseReleased, l.WorkerID, l.Fence, nil)
	return nil
}

func (s *Store) Append(_ context.Context, l core.Lease, e core.Entry, local []core.LocalEffect, done *core.Completion) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[l.RunID]
	if !ok {
		return fmt.Errorf("%w: run %s", core.ErrNotFound, l.RunID)
	}
	if !s.holds(r, l) {
		s.event(r.ID, e.Seq, core.EvFencedRejected, l.WorkerID, l.Fence, map[string]any{"current_fence": r.Fence, "op": "append"})
		return core.ErrFenced
	}
	if e.Seq != r.NextSeq {
		return fmt.Errorf("%w: append seq %d, run is at %d", core.ErrConflict, e.Seq, r.NextSeq)
	}
	now := s.now()
	e.RunID, e.WorkerID, e.Fence, e.CommittedAt = r.ID, l.WorkerID, l.Fence, now
	e.Request, e.Result = cloneRaw(e.Request), cloneRaw(e.Result)
	s.journal[r.ID] = append(s.journal[r.ID], e)
	for i, le := range local {
		s.local = append(s.local, core.LocalEffectRow{RunID: r.ID, Seq: e.Seq, Idx: i, Kind: le.Kind, Data: cloneRaw(le.Data)})
	}
	r.NextSeq++
	r.UpdatedAt = now
	s.event(r.ID, e.Seq, core.EvStepCommitted, l.WorkerID, l.Fence, map[string]any{"kind": e.Kind, "name": e.Name})
	if done != nil {
		r.Status = core.StatusCompleted
		r.Output = cloneRaw(done.Output)
		r.CompletedAt = &now
		r.LeaseOwner = ""
		r.LeaseExpiresAt = time.Time{}
		s.event(r.ID, e.Seq, core.EvRunCompleted, l.WorkerID, l.Fence, nil)
	}
	return nil
}

// UnsafeApplyLocalOnly writes local effect rows without a journal entry and
// without any uniqueness check. Only the simulator's "non-atomic local
// effect" bug mode calls it.
func (s *Store) UnsafeApplyLocalOnly(runID string, seq int, local []core.LocalEffect) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, le := range local {
		s.local = append(s.local, core.LocalEffectRow{RunID: runID, Seq: seq, Idx: i, Kind: le.Kind, Data: cloneRaw(le.Data)})
	}
}

func (s *Store) Fail(_ context.Context, l core.Lease, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[l.RunID]
	if !ok {
		return fmt.Errorf("%w: run %s", core.ErrNotFound, l.RunID)
	}
	if !s.holds(r, l) {
		s.event(r.ID, r.NextSeq, core.EvFencedRejected, l.WorkerID, l.Fence, map[string]any{"current_fence": r.Fence, "op": "fail"})
		return core.ErrFenced
	}
	now := s.now()
	r.Status = core.StatusFailed
	r.Error = reason
	r.CompletedAt = &now
	r.UpdatedAt = now
	r.LeaseOwner = ""
	r.LeaseExpiresAt = time.Time{}
	s.event(r.ID, r.NextSeq, core.EvRunFailed, l.WorkerID, l.Fence, map[string]any{"error": reason})
	return nil
}

func (s *Store) RecordEvent(_ context.Context, ev core.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextEv++
	ev.ID = s.nextEv
	ev.At = s.now()
	ev.Data = cloneRaw(ev.Data)
	s.events = append(s.events, ev)
	return nil
}

// ExpireLeases makes every current lease expired, as if its TTL had passed.
// For tests that need a takeover without waiting.
func (s *Store) ExpireLeases() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.runs {
		if r.LeaseOwner != "" {
			r.LeaseExpiresAt = time.Time{}
		}
	}
}

var _ core.Store = (*Store)(nil)
