// Package sim is a deterministic simulator for the rewind engine, in the
// style of FoundationDB and TigerBeetle simulation testing.
//
// The real engine code (internal/engine) runs unmodified. What changes is
// everything underneath it: the clock is virtual, the store is in-memory,
// the effect service is called in-process, and every concurrent task is a
// goroutine that only runs when the simulator's scheduler hands it the
// baton. Exactly one task runs at a time and every scheduling choice, fault
// and latency comes from one seeded PRNG, so a run is a pure function of its
// seed: the same seed always produces the same interleaving, the same
// crashes and the same final state.
//
// Every interface call the engine makes (store, clock, model, effect
// service) is a yield point. At a yield point the simulator may: kill the
// worker (all of its tasks unwind, in-memory state is lost), freeze the
// whole worker past its lease (producing a zombie that later wakes up and
// tries to write), fail the call before or after it took effect, delay it,
// or deliver an effect request twice, immediately or much later.
package sim

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"time"

	"github.com/kokinedo/rewind/internal/agent"
	"github.com/kokinedo/rewind/internal/core"
	"github.com/kokinedo/rewind/internal/effects"
	"github.com/kokinedo/rewind/internal/engine"
	"github.com/kokinedo/rewind/internal/invariants"
	"github.com/kokinedo/rewind/internal/store/memstore"
)

// Bug selects a deliberately broken variant of the system. The simulator
// must find a violation for each of them; that is the evidence that its
// invariant checks can fail.
type Bug string

const (
	BugNone Bug = ""
	// BugNoFencing makes the store accept writes from stale leases.
	BugNoFencing Bug = "no-fencing"
	// BugKeyPerAttempt derives the idempotency key from the worker as well
	// as (run, step), so a retry by another worker looks like a new request.
	BugKeyPerAttempt Bug = "key-per-attempt"
	// BugNoDedupe removes deduplication from the effect service.
	BugNoDedupe Bug = "no-dedupe"
	// BugNonAtomicLocal writes local effect rows in a separate step before
	// the journal entry instead of in the same transaction.
	BugNonAtomicLocal Bug = "non-atomic-local"
)

// Bugs lists the bug variants.
var Bugs = []Bug{BugNoFencing, BugKeyPerAttempt, BugNoDedupe, BugNonAtomicLocal}

// Options configures one simulation.
type Options struct {
	Seed int64
	Bug  Bug
	// Trace, if set, receives one line per simulator event.
	Trace func(line string)
}

// Stats counts what happened in a simulation.
type Stats struct {
	Runs               int   `json:"runs"`
	Forks              int   `json:"forks"`
	Workers            int   `json:"workers"`
	SchedulerSteps     int   `json:"scheduler_steps"`
	VirtualMillis      int64 `json:"virtual_ms"`
	EntriesCommitted   int   `json:"entries_committed"`
	Crashes            int   `json:"crashes"`
	Freezes            int   `json:"freezes"`
	Takeovers          int   `json:"takeovers"`
	StoreFaults        int   `json:"store_faults"`
	CommitThenError    int   `json:"commit_then_error"`
	ModelFaults        int   `json:"model_faults"`
	EffectLost         int   `json:"effect_requests_lost"`
	EffectRespLost     int   `json:"effect_responses_lost"`
	EffectDupNow       int   `json:"effect_duplicate_deliveries"`
	EffectDupLate      int   `json:"effect_late_duplicate_deliveries"`
	EffectDeliveries   int   `json:"effect_deliveries"`
	EffectsApplied     int   `json:"effects_applied"`
	EffectsDeduped     int   `json:"effects_deduped"`
	StaleWrites        int   `json:"stale_writes_attempted"`
	StaleWritesBlocked int   `json:"stale_writes_rejected"`
	ToolExecutions     int   `json:"tool_executions"`
	ModelCalls         int   `json:"model_calls"`
}

// Add accumulates o into s.
func (s *Stats) Add(o Stats) {
	s.Runs += o.Runs
	s.Forks += o.Forks
	s.Workers += o.Workers
	s.SchedulerSteps += o.SchedulerSteps
	s.VirtualMillis += o.VirtualMillis
	s.EntriesCommitted += o.EntriesCommitted
	s.Crashes += o.Crashes
	s.Freezes += o.Freezes
	s.Takeovers += o.Takeovers
	s.StoreFaults += o.StoreFaults
	s.CommitThenError += o.CommitThenError
	s.ModelFaults += o.ModelFaults
	s.EffectLost += o.EffectLost
	s.EffectRespLost += o.EffectRespLost
	s.EffectDupNow += o.EffectDupNow
	s.EffectDupLate += o.EffectDupLate
	s.EffectDeliveries += o.EffectDeliveries
	s.EffectsApplied += o.EffectsApplied
	s.EffectsDeduped += o.EffectsDeduped
	s.StaleWrites += o.StaleWrites
	s.StaleWritesBlocked += o.StaleWritesBlocked
	s.ToolExecutions += o.ToolExecutions
	s.ModelCalls += o.ModelCalls
}

// Result is the outcome of one simulation.
type Result struct {
	Seed       int64                  `json:"seed"`
	Violations []invariants.Violation `json:"violations,omitempty"`
	Stats      Stats                  `json:"stats"`
	// TraceHash is a digest of every scheduling decision, every fault and
	// the final state. Two simulations of the same seed must agree on it.
	TraceHash string `json:"trace_hash"`
}

// Failed reports whether any invariant was violated.
func (r Result) Failed() bool { return len(r.Violations) > 0 }

type crashSignal struct{}

type task struct {
	id     int
	name   string
	w      *worker
	resume chan struct{}
	wakeAt time.Time
	ctx    context.Context // if non-nil, the task also wakes when ctx is done
	done   bool
	fn     func()
	// resumedAt[runID] is the journal length this task loaded when it began
	// executing the run. Executing a step below it would be re-executing
	// history.
	resumedAt map[string]int
}

type worker struct {
	id          string
	incarnation int
	dead        bool
	frozenUntil time.Time
	tasks       []*task
}

type timed struct {
	at  time.Time
	ord int
	fn  func()
}

// rates are the fault probabilities for one simulation, drawn from the seed
// so that some seeds are calm and some are brutal.
type rates struct {
	crash, freeze               float64 // per scheduler step
	storeBefore, storeAfter     float64 // per store op
	modelErr                    float64
	fxLost, fxRespLost          float64
	fxDupNow, fxDupLate         float64
	slowOp                      float64
	maxCrashes, maxFreezes      int
	faultSteps                  int
	ttl, heartbeat, poll, retry time.Duration
}

// Sim is one simulation in progress.
type Sim struct {
	opt     Options
	rng     *rand.Rand
	now     time.Time
	tasks   []*task
	cur     *task
	yieldCh chan struct{}
	panicV  any
	timers  []timed
	ord     int

	mem     *memstore.Store
	fxStore *effects.MemStorage
	fx      *effects.Service
	workers []*worker
	r       rates
	healing bool
	stuck   bool

	stats      Stats
	hash       interface{ Write([]byte) (int, error) }
	sum        func() []byte
	violations []invariants.Violation
	snapshot   map[string][]core.Entry
	nextRun    int
	runIDs     []string
}

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// Run executes one simulation to completion and checks every invariant.
func Run(opt Options) Result {
	s := &Sim{opt: opt, rng: rand.New(rand.NewSource(opt.Seed)), now: epoch, yieldCh: make(chan struct{})}
	h := sha256.New()
	s.hash, s.sum = h, func() []byte { return h.Sum(nil) }
	s.mem = memstore.New(func() time.Time { return s.now })
	s.fxStore = effects.NewMemStorage(func() time.Time { return s.now })
	s.fx = &effects.Service{Storage: s.fxStore, Dedupe: opt.Bug != BugNoDedupe}
	s.mem.UnsafeSkipFenceCheck = opt.Bug == BugNoFencing
	s.snapshot = map[string][]core.Entry{}
	s.setup()
	s.loop()
	s.finish()
	return Result{Seed: opt.Seed, Violations: s.violations, Stats: s.stats, TraceHash: hex.EncodeToString(s.sum()[:12])}
}

func (s *Sim) tr(format string, args ...any) {
	line := fmt.Sprintf("%8dms ", s.now.Sub(epoch).Milliseconds()) + fmt.Sprintf(format, args...)
	s.hash.Write([]byte(line))
	s.hash.Write([]byte{'\n'})
	if s.opt.Trace != nil {
		s.opt.Trace(line)
	}
}

func (s *Sim) violate(rule, run, format string, args ...any) {
	v := invariants.Violation{Rule: rule, RunID: run, Detail: fmt.Sprintf(format, args...)}
	s.tr("VIOLATION %s", v)
	s.violations = append(s.violations, v)
}

func (s *Sim) chance(p float64) bool { return p > 0 && s.rng.Float64() < p }

func (s *Sim) dur(lo, hi time.Duration) time.Duration {
	if hi <= lo {
		return lo
	}
	return lo + time.Duration(s.rng.Int63n(int64(hi-lo)))
}

func (s *Sim) at(d time.Duration, fn func()) {
	s.ord++
	s.timers = append(s.timers, timed{at: s.now.Add(d), ord: s.ord, fn: fn})
}

var customers = []string{"cus_ada", "cus_bo", "cus_cy", "cus_dee", "cus_eli", "cus_fay", "cus_gus", "cus_hal"}
var reasons = []string{"arrived damaged", "wrong item", "never arrived", "changed my mind"}

func (s *Sim) setup() {
	intensity := s.rng.Float64() // 0 calm .. 1 brutal
	s.r = rates{
		crash:       0.012 * intensity,
		freeze:      0.006 * intensity,
		storeBefore: 0.05 * intensity,
		storeAfter:  0.03 * intensity,
		modelErr:    0.08 * intensity,
		fxLost:      0.12 * intensity,
		fxRespLost:  0.12 * intensity,
		fxDupNow:    0.10 * intensity,
		fxDupLate:   0.10 * intensity,
		slowOp:      0.02 * intensity,
		maxCrashes:  s.rng.Intn(25),
		maxFreezes:  s.rng.Intn(12),
		faultSteps:  2000 + s.rng.Intn(6000),
		ttl:         2 * time.Second,
		heartbeat:   500 * time.Millisecond,
		poll:        100 * time.Millisecond,
		retry:       40 * time.Millisecond,
	}
	nWorkers := 2 + s.rng.Intn(4)
	nRuns := 3 + s.rng.Intn(8)
	nForks := s.rng.Intn(5)
	s.stats.Workers, s.stats.Runs, s.stats.Forks = nWorkers, nRuns, 0
	s.tr("setup seed=%d bug=%q workers=%d runs=%d forks=%d intensity=%.3f", s.opt.Seed, s.opt.Bug, nWorkers, nRuns, nForks, intensity)

	for i := 0; i < nWorkers; i++ {
		w := &worker{id: fmt.Sprintf("w%d", i+1)}
		s.workers = append(s.workers, w)
		s.startWorker(w)
	}
	for i := 0; i < nRuns; i++ {
		model := "careful"
		if s.rng.Intn(2) == 0 {
			model = "fast"
		}
		n := i
		tk := agent.Ticket{Ticket: fmt.Sprintf("T-%d", 1000+n), Customer: customers[s.rng.Intn(len(customers))],
			OrderID: fmt.Sprintf("ord_%d_%d", s.opt.Seed, n), Reason: reasons[s.rng.Intn(len(reasons))], RequestedCents: int64(1000 + s.rng.Intn(30000))}
		seed := s.rng.Int63n(1000)
		s.at(s.dur(0, 3*time.Second), func() {
			id := s.newRunID()
			if _, err := s.mem.CreateRun(context.Background(), core.NewRun{ID: id, Agent: "refund", Model: model, Seed: seed, Input: core.MustJSON(tk)}); err != nil {
				panic(err)
			}
			s.tr("client create %s model=%s", id, model)
		})
	}
	for i := 0; i < nForks; i++ {
		pick, frac, flip, override := s.rng.Intn(1<<30), s.rng.Float64(), s.rng.Intn(3) > 0, s.rng.Intn(3) == 0
		s.at(s.dur(500*time.Millisecond, 12*time.Second), func() { s.fork(pick, frac, flip, override) })
	}
}

func (s *Sim) newRunID() string {
	s.nextRun++
	id := fmt.Sprintf("run-%03d", s.nextRun)
	s.runIDs = append(s.runIDs, id)
	return id
}

// fork is a client action: fork some existing run at some step, usually onto
// the other model, sometimes with a changed input.
func (s *Sim) fork(pick int, frac float64, flip, override bool) {
	if len(s.runIDs) == 0 {
		return
	}
	ctx := context.Background()
	parent, _ := s.mem.GetRun(ctx, s.runIDs[pick%len(s.runIDs)])
	at := int(frac * float64(parent.NextSeq+1))
	if core.ValidateFork(parent, at) != nil {
		at = parent.NextSeq - 1
		if at < 0 || core.ValidateFork(parent, at) != nil {
			return
		}
	}
	fr := core.ForkRequest{NewID: fmt.Sprintf("run-%03d", s.nextRun+1), ParentID: parent.ID, AtSeq: at}
	if flip {
		fr.Model = "fast"
		if parent.Model == "fast" {
			fr.Model = "careful"
		}
	}
	if override {
		var tk agent.Ticket
		_ = json.Unmarshal(parent.Input, &tk)
		tk.OperatorOverride = "approve_full"
		fr.Input = core.MustJSON(tk)
	}
	c, err := s.mem.ForkRun(ctx, fr)
	if err != nil {
		panic(err)
	}
	s.newRunID()
	s.stats.Forks++
	s.tr("client fork %s -> %s at=%d model=%s", parent.ID, c.ID, at, c.Model)
}

func (s *Sim) startWorker(w *worker) {
	w.incarnation++
	w.dead = false
	w.frozenUntil = time.Time{}
	w.tasks = nil
	eng := &engine.Engine{
		Store:  &simStore{s: s, w: w},
		Models: map[string]core.Model{"careful": simModel{s, w, "careful"}, "fast": simModel{s, w, "fast"}},
		Tools:  s.tools(w),
		Clock:  simClock{s},
		Spawn:  simSpawner{s, w},
		Cfg: engine.Config{LeaseTTL: s.r.ttl, HeartbeatEvery: s.r.heartbeat, PollEvery: s.r.poll, MaxSteps: 64,
			StepAttempts: 4, RetryBackoff: s.r.retry, Slots: 1 + s.rng.Intn(2)},
	}
	s.spawn(w, w.id+"/main", func() { eng.RunWorker(context.Background(), w.id) })
	s.tr("worker %s start incarnation=%d", w.id, w.incarnation)
}

func (s *Sim) spawn(w *worker, name string, fn func()) {
	t := &task{id: len(s.tasks), name: name, w: w, resume: make(chan struct{}), wakeAt: s.now, fn: fn, resumedAt: map[string]int{}}
	s.tasks = append(s.tasks, t)
	if w != nil {
		w.tasks = append(w.tasks, t)
	}
	go func() {
		<-t.resume
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(crashSignal); !ok {
					s.panicV = r
				}
			}
			t.done = true
			s.yieldCh <- struct{}{}
		}()
		if t.w != nil && t.w.dead {
			panic(crashSignal{})
		}
		t.fn()
	}()
}

// yield parks the current task until the scheduler resumes it. It is the
// only place a task can lose the baton, and the only place a crash lands.
func (s *Sim) yield(wakeAt time.Time, ctx context.Context) {
	t := s.cur
	if t.w != nil && t.w.dead {
		panic(crashSignal{})
	}
	t.wakeAt, t.ctx = wakeAt, ctx
	s.yieldCh <- struct{}{}
	<-t.resume
	t.ctx = nil
	if t.w != nil && t.w.dead {
		panic(crashSignal{})
	}
}

// latency yields for a simulated I/O delay.
func (s *Sim) latency() {
	d := s.dur(time.Millisecond, 25*time.Millisecond)
	if !s.healing && s.chance(s.r.slowOp) {
		d = s.dur(s.r.ttl/2, s.r.ttl*2) // a call slow enough to outlive a lease
	}
	s.yield(s.now.Add(d), nil)
}

func (s *Sim) run(t *task) {
	s.cur = t
	t.resume <- struct{}{}
	<-s.yieldCh
	s.cur = nil
	if s.panicV != nil {
		panic(fmt.Sprintf("seed %d: task %s panicked: %v", s.opt.Seed, t.name, s.panicV))
	}
}

func (s *Sim) runnable(t *task) bool {
	if t.done {
		return false
	}
	if t.w != nil {
		if t.w.dead {
			return true
		}
		if s.now.Before(t.w.frozenUntil) {
			return false
		}
	}
	return !s.now.Before(t.wakeAt) || (t.ctx != nil && t.ctx.Err() != nil)
}

func (s *Sim) kill(w *worker) {
	w.dead = true
	for _, t := range w.tasks {
		for !t.done {
			s.run(t) // each resume panics with crashSignal and unwinds
		}
	}
}

func (s *Sim) allSettled() bool {
	if len(s.timers) > 0 {
		return false
	}
	runs, _ := s.mem.ListRuns(context.Background(), core.ListOptions{})
	for _, r := range runs {
		if !r.Status.Terminal() {
			return false
		}
	}
	return len(runs) > 0
}

const maxSteps = 600000

func (s *Sim) loop() {
	for step := 0; ; step++ {
		s.stats.SchedulerSteps = step
		if step >= maxSteps {
			s.violate("liveness", "", "runs still incomplete after %d scheduler steps (%s virtual)", step, s.now.Sub(epoch))
			return
		}
		if !s.healing && step >= s.r.faultSteps {
			s.heal()
		}
		// Due timers fire first, in (time, creation) order.
		sort.SliceStable(s.timers, func(i, j int) bool {
			if !s.timers[i].at.Equal(s.timers[j].at) {
				return s.timers[i].at.Before(s.timers[j].at)
			}
			return s.timers[i].ord < s.timers[j].ord
		})
		for len(s.timers) > 0 && !s.timers[0].at.After(s.now) {
			fn := s.timers[0].fn
			s.timers = s.timers[1:]
			fn()
		}
		if s.allSettled() {
			return
		}
		if !s.healing {
			s.injectProcessFault()
		}
		if step%256 == 0 {
			s.checkPrefix()
		}
		var ready []*task
		for _, t := range s.tasks {
			if s.runnable(t) {
				ready = append(ready, t)
			}
		}
		if len(ready) == 0 {
			if s.advance(); s.stuck {
				return
			}
			continue
		}
		t := ready[s.rng.Intn(len(ready))]
		s.run(t)
	}
}

// advance moves the virtual clock to the next moment anything can happen.
func (s *Sim) advance() {
	var next time.Time
	consider := func(t time.Time) {
		if t.After(s.now) && (next.IsZero() || t.Before(next)) {
			next = t
		}
	}
	for _, t := range s.tasks {
		if t.done {
			continue
		}
		at := t.wakeAt
		if t.w != nil && t.w.frozenUntil.After(at) {
			at = t.w.frozenUntil
		}
		consider(at)
	}
	for _, tm := range s.timers {
		consider(tm.at)
	}
	if next.IsZero() {
		// Nothing is scheduled and nothing is runnable: a deadlock.
		s.violate("liveness", "", "deadlock: no runnable task and no pending timer")
		s.stuck = true
		return
	}
	s.now = next
}

func (s *Sim) injectProcessFault() {
	if s.stats.Crashes < s.r.maxCrashes && s.chance(s.r.crash) {
		var alive []*worker
		for _, w := range s.workers {
			if !w.dead {
				alive = append(alive, w)
			}
		}
		if len(alive) > 0 {
			w := alive[s.rng.Intn(len(alive))]
			s.stats.Crashes++
			s.tr("FAULT crash %s", w.id)
			s.kill(w)
			s.at(s.dur(50*time.Millisecond, 3*time.Second), func() {
				if w.dead {
					s.startWorker(w)
				}
			})
		}
	}
	if s.stats.Freezes < s.r.maxFreezes && s.chance(s.r.freeze) {
		w := s.workers[s.rng.Intn(len(s.workers))]
		if !w.dead && !s.now.Before(w.frozenUntil) {
			d := s.dur(s.r.ttl, s.r.ttl*3)
			w.frozenUntil = s.now.Add(d)
			s.stats.Freezes++
			s.tr("FAULT freeze %s for %s", w.id, d)
		}
	}
}

// heal ends the fault phase. From here on nothing fails, so every run must
// finish; if one does not, that is a liveness bug.
func (s *Sim) heal() {
	s.healing = true
	s.tr("heal")
	for _, w := range s.workers {
		w.frozenUntil = time.Time{}
		if w.dead {
			s.startWorker(w)
		}
	}
}

// checkPrefix asserts journals only ever grow: what was observed before is a
// prefix of what is observed now.
func (s *Sim) checkPrefix() {
	ctx := context.Background()
	for _, id := range s.runIDs {
		j, err := s.mem.Journal(ctx, id)
		if err != nil {
			continue
		}
		old := s.snapshot[id]
		if len(j) < len(old) {
			s.violate("journal-append-only", id, "journal shrank from %d to %d entries", len(old), len(j))
		} else {
			for i := range old {
				if !core.EntryEqual(old[i], j[i]) {
					s.violate("journal-append-only", id, "entry %d changed after it was committed", i)
					break
				}
			}
		}
		s.snapshot[id] = j
	}
}

func (s *Sim) finish() {
	ctx := context.Background()
	// Stop every worker so no goroutine outlives the simulation.
	for _, w := range s.workers {
		if !w.dead {
			s.kill(w)
		}
	}
	s.checkPrefix()
	runs, _ := s.mem.ListRuns(ctx, core.ListOptions{})
	world := invariants.World{Runs: runs, Journals: map[string][]core.Entry{}}
	for _, r := range runs {
		world.Journals[r.ID], _ = s.mem.Journal(ctx, r.ID)
		for _, e := range world.Journals[r.ID] {
			if e.RunID == r.ID {
				s.stats.EntriesCommitted++
			}
		}
	}
	world.Local, _ = s.mem.LocalEffects(ctx, "")
	world.Effects, _ = s.fxStore.List(ctx)
	events, _ := s.mem.Events(ctx, "", 0, 0)
	for _, ev := range events {
		if ev.Type == core.EvLeaseAcquired {
			var d struct {
				Takeover bool `json:"takeover"`
			}
			_ = json.Unmarshal(ev.Data, &d)
			if d.Takeover {
				s.stats.Takeovers++
			}
		}
	}
	s.stats.Runs = len(runs)
	s.stats.VirtualMillis = s.now.Sub(epoch).Milliseconds()
	s.violations = append(s.violations, invariants.Check(world)...)
	final, _ := json.Marshal(struct {
		R []core.Run
		J map[string][]core.Entry
		L []core.LocalEffectRow
		E []effects.Record
	}{runs, world.Journals, world.Local, world.Effects})
	s.hash.Write(final)
}

// ---- the interfaces the engine sees ----

type simClock struct{ s *Sim }

func (c simClock) Now() time.Time { return c.s.now }
func (c simClock) Sleep(ctx context.Context, d time.Duration) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	c.s.yield(c.s.now.Add(d), ctx)
	return ctx.Err()
}

type simSpawner struct {
	s *Sim
	w *worker
}

func (sp simSpawner) Go(name string, fn func()) { sp.s.spawn(sp.w, sp.w.id+"/"+name, fn) }

var errInjected = errors.New("sim: injected fault")

// simStore puts a network between the engine and the store.
type simStore struct {
	s *Sim
	w *worker
}

// io simulates one round trip. It reports whether the request is lost before
// reaching the store, and whether the response is lost after the store acted.
func (st *simStore) io(op string, mutating bool) (lostBefore, lostAfter bool) {
	s := st.s
	s.latency()
	if s.healing {
		return false, false
	}
	if s.chance(s.r.storeBefore) {
		s.stats.StoreFaults++
		s.tr("%s store.%s FAULT request lost", st.w.id, op)
		return true, false
	}
	if mutating && s.chance(s.r.storeAfter) {
		s.stats.StoreFaults++
		return false, true
	}
	return false, false
}

func (st *simStore) CreateRun(ctx context.Context, nr core.NewRun) (core.Run, error) {
	return st.s.mem.CreateRun(ctx, nr)
}
func (st *simStore) ForkRun(ctx context.Context, fr core.ForkRequest) (core.Run, error) {
	return st.s.mem.ForkRun(ctx, fr)
}
func (st *simStore) ListRuns(ctx context.Context, o core.ListOptions) ([]core.Run, error) {
	return st.s.mem.ListRuns(ctx, o)
}
func (st *simStore) Events(ctx context.Context, id string, after int64, limit int) ([]core.Event, error) {
	return st.s.mem.Events(ctx, id, after, limit)
}
func (st *simStore) LocalEffects(ctx context.Context, id string) ([]core.LocalEffectRow, error) {
	return st.s.mem.LocalEffects(ctx, id)
}

func (st *simStore) GetRun(ctx context.Context, id string) (core.Run, error) {
	if lost, _ := st.io("get_run", false); lost {
		return core.Run{}, errInjected
	}
	return st.s.mem.GetRun(ctx, id)
}

func (st *simStore) Journal(ctx context.Context, id string) ([]core.Entry, error) {
	if lost, _ := st.io("journal", false); lost {
		return nil, errInjected
	}
	j, err := st.s.mem.Journal(ctx, id)
	if err == nil {
		// Remember how much history this task resumed with.
		st.s.cur.resumedAt[id] = len(j)
	}
	return j, err
}

func (st *simStore) Acquire(ctx context.Context, workerID string, ttl time.Duration) (*core.Lease, error) {
	lost, lostAfter := st.io("acquire", true)
	if lost {
		return nil, errInjected
	}
	l, err := st.s.mem.Acquire(ctx, workerID, ttl)
	if l != nil {
		st.s.tr("%s acquire %s fence=%d", st.w.id, l.RunID, l.Fence)
	}
	if lostAfter {
		st.s.tr("%s store.acquire FAULT response lost", st.w.id)
		return nil, errInjected
	}
	return l, err
}

func (st *simStore) Heartbeat(ctx context.Context, l core.Lease, ttl time.Duration) error {
	lost, lostAfter := st.io("heartbeat", true)
	if lost {
		return errInjected
	}
	err := st.s.mem.Heartbeat(ctx, l, ttl)
	if lostAfter {
		return errInjected
	}
	return err
}

func (st *simStore) Release(ctx context.Context, l core.Lease) error {
	lost, lostAfter := st.io("release", true)
	if lost {
		return errInjected
	}
	err := st.s.mem.Release(ctx, l)
	if lostAfter {
		return errInjected
	}
	return err
}

func (st *simStore) Append(ctx context.Context, l core.Lease, e core.Entry, local []core.LocalEffect, done *core.Completion) error {
	s := st.s
	lost, lostAfter := st.io("append", true)
	if lost {
		return errInjected
	}
	if s.opt.Bug == BugNonAtomicLocal && len(local) > 0 {
		// The bug: effect rows first, journal entry in a second step, with
		// a window in between where the worker can die.
		s.mem.UnsafeApplyLocalOnly(l.RunID, e.Seq, local)
		local = nil
		s.latency()
	}
	// Oracle: is this write coming from a lease that is no longer current?
	cur, _ := s.mem.GetRun(ctx, l.RunID)
	stale := cur.Fence != l.Fence || cur.LeaseOwner != l.WorkerID || cur.Status.Terminal()
	if stale {
		s.stats.StaleWrites++
	}
	err := s.mem.Append(ctx, l, e, local, done)
	switch {
	case stale && err == nil:
		s.violate("fenced-write-accepted", l.RunID, "append of seq %d by %s with fence %d was accepted; current fence is %d owned by %q", e.Seq, l.WorkerID, l.Fence, cur.Fence, cur.LeaseOwner)
	case stale && errors.Is(err, core.ErrFenced):
		s.stats.StaleWritesBlocked++
	}
	s.tr("%s append %s seq=%d %s/%s fence=%d -> %v", st.w.id, l.RunID, e.Seq, e.Kind, e.Name, l.Fence, err)
	if lostAfter {
		if err == nil {
			s.stats.CommitThenError++
		}
		s.tr("%s store.append FAULT response lost", st.w.id)
		return errInjected
	}
	return err
}

func (st *simStore) Fail(ctx context.Context, l core.Lease, reason string) error {
	if lost, _ := st.io("fail", false); lost {
		return errInjected
	}
	st.s.tr("%s fail %s: %s", st.w.id, l.RunID, reason)
	return st.s.mem.Fail(ctx, l, reason)
}

func (st *simStore) RecordEvent(ctx context.Context, ev core.Event) error {
	if lost, _ := st.io("event", false); lost {
		return errInjected
	}
	return st.s.mem.RecordEvent(ctx, ev)
}

// simModel is a scripted model behind a slow, sometimes failing connection.
type simModel struct {
	s       *Sim
	w       *worker
	variant string
}

func (m simModel) Name() string { return m.variant }
func (m simModel) Next(_ context.Context, req core.ModelRequest) (core.Action, error) {
	s := m.s
	s.latency()
	s.stats.ModelCalls++
	m.reexecCheck(req.RunID, len(req.History))
	if !s.healing && s.chance(s.r.modelErr) {
		s.stats.ModelFaults++
		return core.Action{}, errInjected
	}
	return agent.Decide(m.variant, req.Seed, req.Input, req.History)
}

// reexecCheck is the "resume does not re-execute history" oracle: a task
// that resumed a run with n journaled entries must never run a step below n.
func (m simModel) reexecCheck(runID string, seq int) {
	if n, ok := m.s.cur.resumedAt[runID]; ok && seq < n {
		m.s.violate("no-reexecution", runID, "%s executed step %d after resuming with %d journaled entries", m.w.id, seq, n)
	}
}

// tools wraps the real tools so the simulator can count executions and
// check that history is never re-executed.
func (s *Sim) tools(w *worker) map[string]core.Tool {
	real := agent.Tools(&simEffects{s: s, w: w})
	out := map[string]core.Tool{}
	for name, t := range real {
		out[name] = simTool{s: s, w: w, t: t}
	}
	return out
}

type simTool struct {
	s *Sim
	w *worker
	t core.Tool
}

func (t simTool) Spec() core.ToolSpec { return t.t.Spec() }
func (t simTool) Execute(ctx context.Context, call core.ToolCall) (core.ToolResult, error) {
	t.s.stats.ToolExecutions++
	simModel{s: t.s, w: t.w}.reexecCheck(call.RunID, call.Seq)
	if t.t.Spec().Effect != core.EffectExternal {
		t.s.latency()
	}
	return t.t.Execute(ctx, call)
}

// simEffects is the network between the engine and the effect service.
type simEffects struct {
	s *Sim
	w *worker
}

func (f *simEffects) Do(ctx context.Context, kind, key string, payload json.RawMessage) (agent.EffectResult, error) {
	var none agent.EffectResult
	s := f.s
	if s.opt.Bug == BugKeyPerAttempt {
		key = fmt.Sprintf("%s/%s.%d", key, f.w.id, f.w.incarnation)
	}
	s.latency()
	if !s.healing && s.chance(s.r.fxLost) {
		s.stats.EffectLost++
		s.tr("%s effect %s %s FAULT request lost", f.w.id, kind, key)
		return none, errInjected
	}
	rec, replayed, err := s.deliver(kind, key, payload)
	if !s.healing {
		if s.chance(s.r.fxDupNow) {
			s.stats.EffectDupNow++
			_, _, _ = s.deliver(kind, key, payload) // the network delivered it twice
		}
		if s.chance(s.r.fxDupLate) {
			// A copy of the request is stuck in a queue somewhere and
			// arrives later, possibly after the run has moved on or ended.
			s.stats.EffectDupLate++
			p := append(json.RawMessage(nil), payload...)
			s.at(s.dur(100*time.Millisecond, 20*time.Second), func() { _, _, _ = s.deliver(kind, key, p) })
		}
	}
	if err != nil {
		if errors.Is(err, effects.ErrKeyReuse) || errors.Is(err, effects.ErrBadRequest) {
			return none, &agent.PermanentError{Msg: err.Error()}
		}
		return none, err
	}
	if !s.healing && s.chance(s.r.fxRespLost) {
		s.stats.EffectRespLost++
		s.tr("%s effect %s %s FAULT response lost", f.w.id, kind, key)
		return none, errInjected
	}
	return agent.EffectResult{Response: rec.Response, Replayed: replayed}, nil
}

func (s *Sim) deliver(kind, key string, payload json.RawMessage) (effects.Record, bool, error) {
	s.stats.EffectDeliveries++
	rec, replayed, err := s.fx.Apply(context.Background(), kind, key, payload)
	if err == nil {
		if replayed {
			s.stats.EffectsDeduped++
		} else {
			s.stats.EffectsApplied++
		}
	}
	s.tr("effect %s %s replayed=%v err=%v", kind, key, replayed, err)
	return rec, replayed, err
}

var _ core.Store = (*simStore)(nil)
