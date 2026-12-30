// Package engine executes agent runs durably. It talks to the world only
// through the interfaces in package core, which is what lets the simulator
// run this exact code under injected crashes, delays and partitions.
//
// The engine is crash-only: on any error whose outcome is uncertain it drops
// its in-memory state and lets the run be leased again. All correctness
// comes from the journal and the fence, never from in-memory bookkeeping.
package engine

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/kokinedo/rewind/internal/core"
)

// Config tunes leases and retries.
type Config struct {
	LeaseTTL       time.Duration // how long a lease lasts without a heartbeat
	HeartbeatEvery time.Duration // must be well under LeaseTTL
	PollEvery      time.Duration // idle wait between Acquire attempts
	MaxSteps       int           // journal length at which a run is failed
	StepAttempts   int           // attempts per model or tool call before giving the run up
	RetryBackoff   time.Duration
	Slots          int // concurrent runs per worker
}

// DefaultConfig is tuned for interactive use.
func DefaultConfig() Config {
	return Config{LeaseTTL: 5 * time.Second, HeartbeatEvery: time.Second, PollEvery: 200 * time.Millisecond,
		MaxSteps: 64, StepAttempts: 4, RetryBackoff: 100 * time.Millisecond, Slots: 4}
}

// Hooks let tests and the chaos harness observe or perturb the engine.
type Hooks struct {
	// Gate is called at named points. The chaos worker uses it to freeze
	// the whole process past its lease, which is how real zombie writers are
	// produced; the demo recorder uses it to hold a step open long enough to
	// kill the worker inside it.
	Gate func(ctx context.Context, p GatePoint)
}

// GatePoint identifies where in a step a Gate call happens.
type GatePoint struct {
	// Point is "heartbeat", "before_tool" or "before_commit".
	Point string
	Lease core.Lease
	Seq   int
	// Name is the tool or model name of the step ("" for heartbeats).
	Name string
}

// Engine runs agent steps. All fields are read-only after construction.
type Engine struct {
	Store  core.Store
	Models map[string]core.Model
	Tools  map[string]core.Tool
	Clock  core.Clock
	Spawn  core.Spawner
	Cfg    Config
	Hooks  Hooks
	Logf   func(format string, args ...any)
}

var errLeaseLost = errors.New("lease lost")

func (e *Engine) logf(format string, args ...any) {
	if e.Logf != nil {
		e.Logf(format, args...)
	}
}

func (e *Engine) gate(ctx context.Context, point string, l core.Lease, seq int, name string) {
	if e.Hooks.Gate != nil {
		e.Hooks.Gate(ctx, GatePoint{Point: point, Lease: l, Seq: seq, Name: name})
	}
}

// ToolSpecs returns the registered tools in name order.
func (e *Engine) ToolSpecs() []core.ToolSpec {
	specs := make([]core.ToolSpec, 0, len(e.Tools))
	for _, t := range e.Tools {
		specs = append(specs, t.Spec())
	}
	sort.Slice(specs, func(i, j int) bool { return specs[i].Name < specs[j].Name })
	return specs
}

// RunWorker leases and executes runs until ctx is done. It starts Cfg.Slots
// concurrent slots (through the Spawner) and blocks in the calling task until
// ctx is done.
func (e *Engine) RunWorker(ctx context.Context, workerID string) {
	slots := e.Cfg.Slots
	if slots < 1 {
		slots = 1
	}
	for i := 1; i < slots; i++ {
		e.Spawn.Go(fmt.Sprintf("%s/slot%d", workerID, i), func() { e.slot(ctx, workerID) })
	}
	e.slot(ctx, workerID)
}

func (e *Engine) slot(ctx context.Context, workerID string) {
	for ctx.Err() == nil {
		l, err := e.Store.Acquire(ctx, workerID, e.Cfg.LeaseTTL)
		if err != nil {
			e.logf("worker %s: acquire: %v", workerID, err)
		}
		if err != nil || l == nil {
			if e.Clock.Sleep(ctx, e.Cfg.PollEvery) != nil {
				return
			}
			continue
		}
		err = e.Execute(ctx, *l)
		switch {
		case err == nil:
		case errors.Is(err, core.ErrFenced) || errors.Is(err, errLeaseLost):
			// Someone else owns the run now. Nothing to release.
			e.logf("worker %s: run %s: stopped, %v", workerID, l.RunID, err)
		default:
			// Outcome uncertain. Drop everything we know and hand the run
			// back; whoever leases it next rebuilds state from the journal.
			e.logf("worker %s: run %s: abandoned, %v", workerID, l.RunID, err)
			_ = e.Store.Release(ctx, *l)
			if e.Clock.Sleep(ctx, e.Cfg.PollEvery) != nil {
				return
			}
		}
	}
}

// Execute drives one leased run until it completes, fails, the lease is
// lost, or an error leaves the outcome of a step unknown.
func (e *Engine) Execute(parent context.Context, l core.Lease) error {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	e.Spawn.Go("heartbeat/"+l.RunID, func() { e.heartbeat(ctx, cancel, l) })

	run, err := e.Store.GetRun(ctx, l.RunID)
	if err != nil {
		return fmt.Errorf("load run: %w", err)
	}
	// Resume: everything already in the journal is taken as-is. No recorded
	// step is ever executed again; execution continues at len(journal).
	journal, err := e.Store.Journal(ctx, l.RunID)
	if err != nil {
		return fmt.Errorf("load journal: %w", err)
	}
	for {
		if ctx.Err() != nil {
			return ctxErr(ctx)
		}
		if len(journal) >= e.Cfg.MaxSteps {
			return e.fail(ctx, l, fmt.Sprintf("step limit %d reached", e.Cfg.MaxSteps))
		}
		entry, done, err := e.step(ctx, l, run, journal)
		if err != nil {
			var perm permanentError
			if errors.As(err, &perm) {
				return e.fail(ctx, l, perm.Error())
			}
			if ctx.Err() != nil {
				return ctxErr(ctx)
			}
			return err
		}
		if done {
			return nil
		}
		// The entry is committed. Only now may its result influence the run.
		journal = append(journal, entry)
	}
}

func ctxErr(ctx context.Context) error {
	if c := context.Cause(ctx); c != nil {
		return c
	}
	return ctx.Err()
}

type permanentError struct{ msg string }

func (p permanentError) Error() string { return p.msg }

func (e *Engine) fail(ctx context.Context, l core.Lease, reason string) error {
	if err := e.Store.Fail(ctx, l, reason); err != nil {
		return err
	}
	return nil
}

// step executes and commits the step at seq == len(journal).
func (e *Engine) step(ctx context.Context, l core.Lease, run core.Run, journal []core.Entry) (core.Entry, bool, error) {
	seq := len(journal)
	if seq > 0 && journal[seq-1].Kind == core.KindModel {
		act, err := core.ActionOf(journal[seq-1])
		if err != nil {
			return core.Entry{}, false, permanentError{"corrupt journal: " + err.Error()}
		}
		if act.Finish {
			// A finish entry is committed together with the completion, so a
			// leasable run can never end in one.
			return core.Entry{}, false, permanentError{"journal ends in a finish action but run is not completed"}
		}
		return e.toolStep(ctx, l, run, seq, act)
	}
	return e.modelStep(ctx, l, run, journal)
}

func (e *Engine) modelStep(ctx context.Context, l core.Lease, run core.Run, journal []core.Entry) (core.Entry, bool, error) {
	seq := len(journal)
	model, ok := e.Models[run.Model]
	if !ok {
		return core.Entry{}, false, permanentError{fmt.Sprintf("unknown model %q", run.Model)}
	}
	e.started(ctx, l, seq, core.KindModel, run.Model, "")
	req := core.ModelRequest{RunID: run.ID, Seed: run.Seed, Input: run.Input, History: journal, Tools: e.ToolSpecs()}
	var act core.Action
	var lastErr error
	invalid := 0
	for attempt := 1; ; attempt++ {
		var err error
		act, err = model.Next(ctx, req)
		if err == nil {
			err = act.Validate()
			if err == nil && !act.Finish {
				if _, ok := e.Tools[act.Tool]; !ok {
					err = fmt.Errorf("model asked for unknown tool %q", act.Tool)
				}
			}
			if err != nil {
				invalid++
			}
		}
		if err == nil {
			break
		}
		lastErr = err
		if ctx.Err() != nil {
			return core.Entry{}, false, ctxErr(ctx)
		}
		if attempt >= e.Cfg.StepAttempts {
			if invalid == attempt {
				// The model answered every time and never produced a usable
				// action. Retrying forever will not help.
				return core.Entry{}, false, permanentError{"model output invalid: " + lastErr.Error()}
			}
			return core.Entry{}, false, fmt.Errorf("model call: %w", lastErr)
		}
		e.retry(ctx, l, seq, attempt, err)
		if e.Clock.Sleep(ctx, e.Cfg.RetryBackoff*time.Duration(attempt)) != nil {
			return core.Entry{}, false, ctxErr(ctx)
		}
	}
	entry := core.Entry{
		RunID: run.ID, Seq: seq, Kind: core.KindModel, Name: run.Model,
		Request: core.MustJSON(core.ModelRequestRecord{Model: run.Model, HistoryLen: seq, InputDigest: core.Digest(core.Canonical(run.Input))}),
		Result:  core.MustJSON(act),
	}
	var done *core.Completion
	if act.Finish {
		done = &core.Completion{Output: act.Output}
	}
	e.gate(ctx, "before_commit", l, seq, run.Model)
	if err := e.Store.Append(ctx, l, entry, nil, done); err != nil {
		return core.Entry{}, false, fmt.Errorf("commit model step %d: %w", seq, err)
	}
	entry.WorkerID, entry.Fence = l.WorkerID, l.Fence
	return entry, act.Finish, nil
}

func (e *Engine) toolStep(ctx context.Context, l core.Lease, run core.Run, seq int, act core.Action) (core.Entry, bool, error) {
	tool, ok := e.Tools[act.Tool]
	if !ok {
		return core.Entry{}, false, permanentError{fmt.Sprintf("journal asks for unknown tool %q", act.Tool)}
	}
	key := core.IdemKey(run.ID, seq)
	e.started(ctx, l, seq, core.KindTool, act.Tool, key)
	call := core.ToolCall{RunID: run.ID, Seq: seq, IdemKey: key, Args: act.Args, Input: run.Input}
	var res core.ToolResult
	for attempt := 1; ; attempt++ {
		e.gate(ctx, "before_tool", l, seq, act.Tool)
		var err error
		res, err = tool.Execute(ctx, call)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return core.Entry{}, false, ctxErr(ctx)
		}
		if attempt >= e.Cfg.StepAttempts {
			return core.Entry{}, false, fmt.Errorf("tool %s: %w", act.Tool, err)
		}
		// Retrying is safe for every effect class: pure tools have nothing
		// to duplicate, local effects are not written until Append, and
		// external tools present the same idempotency key again.
		e.retry(ctx, l, seq, attempt, err)
		if e.Clock.Sleep(ctx, e.Cfg.RetryBackoff*time.Duration(attempt)) != nil {
			return core.Entry{}, false, ctxErr(ctx)
		}
	}
	entry := core.Entry{
		RunID: run.ID, Seq: seq, Kind: core.KindTool, Name: act.Tool, IdemKey: key,
		Request: core.MustJSON(core.ToolRequestRecord{Tool: act.Tool, Args: act.Args}),
		Result:  res.Result,
	}
	if res.Replayed {
		// The receiver had already applied this key: an earlier attempt of
		// this step got that far and then died or lost the response.
		_ = e.Store.RecordEvent(ctx, core.Event{RunID: l.RunID, Seq: seq, Type: core.EvEffectReplayed, WorkerID: l.WorkerID, Fence: l.Fence,
			Data: core.MustJSON(map[string]any{"tool": act.Tool, "idem_key": key})})
	}
	e.gate(ctx, "before_commit", l, seq, act.Tool)
	if err := e.Store.Append(ctx, l, entry, res.Local, nil); err != nil {
		return core.Entry{}, false, fmt.Errorf("commit tool step %d: %w", seq, err)
	}
	entry.WorkerID, entry.Fence = l.WorkerID, l.Fence
	return entry, false, nil
}

func (e *Engine) started(ctx context.Context, l core.Lease, seq int, kind core.EntryKind, name, key string) {
	data := map[string]any{"kind": kind, "name": name}
	if key != "" {
		data["idem_key"] = key
	}
	_ = e.Store.RecordEvent(ctx, core.Event{RunID: l.RunID, Seq: seq, Type: core.EvStepStarted, WorkerID: l.WorkerID, Fence: l.Fence, Data: core.MustJSON(data)})
}

func (e *Engine) retry(ctx context.Context, l core.Lease, seq, attempt int, err error) {
	_ = e.Store.RecordEvent(ctx, core.Event{RunID: l.RunID, Seq: seq, Type: core.EvStepRetry, WorkerID: l.WorkerID, Fence: l.Fence,
		Data: core.MustJSON(map[string]any{"attempt": attempt, "error": err.Error()})})
}

// heartbeat extends the lease until ctx is done. If the store says the lease
// is gone it cancels the run's context so the worker stops promptly. That is
// a courtesy, not a safety mechanism: a worker that never notices is still
// stopped by the fence check on its next write.
func (e *Engine) heartbeat(ctx context.Context, cancel context.CancelCauseFunc, l core.Lease) {
	for {
		if e.Clock.Sleep(ctx, e.Cfg.HeartbeatEvery) != nil {
			return
		}
		e.gate(ctx, "heartbeat", l, -1, "")
		err := e.Store.Heartbeat(ctx, l, e.Cfg.LeaseTTL)
		if errors.Is(err, core.ErrLeaseLost) {
			cancel(errLeaseLost)
			return
		}
	}
}

// RealClock is the production Clock.
type RealClock struct{}

func (RealClock) Now() time.Time { return time.Now() }
func (RealClock) Sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// GoSpawner is the production Spawner.
type GoSpawner struct{}

func (GoSpawner) Go(_ string, fn func()) { go fn() }
