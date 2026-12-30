// Package chaos is the real-process chaos test. Where the simulator runs the
// engine against simulated storage and a simulated network, this harness
// uses nothing simulated: worker OS processes, a real Postgres, the effect
// service as its own process with its own database, HTTP between them. It
// terminates workers with os.Process.Kill at random moments while they
// execute runs, then checks the same invariants (package invariants) against
// what is actually in Postgres and in the effect service.
package chaos

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"runtime"
	"sync"
	"time"

	"github.com/kokinedo/rewind/internal/agent"
	"github.com/kokinedo/rewind/internal/core"
	"github.com/kokinedo/rewind/internal/effects"
	"github.com/kokinedo/rewind/internal/invariants"
	"github.com/kokinedo/rewind/internal/pgutil"
	"github.com/kokinedo/rewind/internal/store/pgstore"
	"github.com/kokinedo/rewind/internal/supervisor"
)

// Span is a duration range.
type Span struct{ Min, Max time.Duration }

// Config configures a chaos run.
type Config struct {
	Binary  string // path to the rewind binary
	BaseDSN string // any DSN on the target server; databases are derived from it
	// EffectsAddr is where the effect service listens, for example 127.0.0.1:8111.
	EffectsAddr string
	Runs        int
	Forks       int
	Workers     int
	Slots       int
	Seed        int64
	// A random worker is terminated every KillEvery and restarted Restart later.
	KillEvery Span
	Restart   Span
	LeaseTTL  time.Duration
	// StallRate is the per-commit probability that a worker freezes past its
	// lease and then tries to commit (a zombie writer).
	StallRate float64
	// EffectFailRate is the probability, each, that the effect service drops
	// a request before applying it or drops the response after applying it.
	EffectFailRate float64
	// NoDedupe turns off deduplication in the effect service. This is the
	// negative control: duplicates should then appear.
	NoDedupe bool
	Timeout  time.Duration
	LogDir   string
	Out      io.Writer
}

// Report is the measured outcome of a chaos run.
type Report struct {
	Platform      string    `json:"platform"`
	StartedAt     time.Time `json:"started_at"`
	Seed          int64     `json:"seed"`
	DurationMS    int64     `json:"duration_ms"`
	Dedupe        bool      `json:"dedupe"`
	Workers       int       `json:"workers"`
	SlotsPerWork  int       `json:"slots_per_worker"`
	LeaseTTLMS    int64     `json:"lease_ttl_ms"`
	RunsSubmitted int       `json:"runs_submitted"`
	ForksCreated  int       `json:"forks_created"`
	RunsCompleted int       `json:"runs_completed"`
	RunsFailed    int       `json:"runs_failed"`
	RunsUnfinish  int       `json:"runs_unfinished"`

	JournalEntries int `json:"journal_entries"`
	ExternalSteps  int `json:"external_tool_steps"`
	LocalSteps     int `json:"local_tool_steps"`

	Kills           int `json:"worker_kills"`
	KillsInFlight   int `json:"kills_while_holding_a_run"`
	RunsInterrupted int `json:"run_leases_orphaned_by_kills"`
	Takeovers       int `json:"lease_takeovers"`
	Stalls          int `json:"worker_stalls"`
	FencedRejected  int `json:"fenced_writes_rejected"`
	StepRetries     int `json:"step_retries"`

	EffectRecords        int `json:"effect_records"`
	EffectDeliveries     int `json:"effect_deliveries"`
	RedeliveriesAbsorbed int `json:"redeliveries_absorbed_by_dedupe"`
	KeysRedelivered      int `json:"keys_delivered_more_than_once"`
	DuplicateEffects     int `json:"duplicate_effects"`
	LocalRows            int `json:"local_effect_rows"`

	Violations     []invariants.Violation `json:"violations"`
	ViolationCount int                    `json:"violation_count"`
	ByRule         map[string]int         `json:"violations_by_rule,omitempty"`
}

func (c *Config) defaults() {
	if c.Runs == 0 {
		c.Runs = 200
	}
	if c.Workers == 0 {
		c.Workers = 6
	}
	if c.Slots == 0 {
		c.Slots = 4
	}
	if c.KillEvery == (Span{}) {
		c.KillEvery = Span{150 * time.Millisecond, 700 * time.Millisecond}
	}
	if c.Restart == (Span{}) {
		c.Restart = Span{100 * time.Millisecond, 1200 * time.Millisecond}
	}
	if c.LeaseTTL == 0 {
		c.LeaseTTL = 1500 * time.Millisecond
	}
	if c.Timeout == 0 {
		c.Timeout = 10 * time.Minute
	}
	if c.EffectsAddr == "" {
		c.EffectsAddr = "127.0.0.1:8111"
	}
	if c.Out == nil {
		c.Out = io.Discard
	}
}

func between(rng *rand.Rand, s Span) time.Duration {
	if s.Max <= s.Min {
		return s.Min
	}
	return s.Min + time.Duration(rng.Int63n(int64(s.Max-s.Min)))
}

func waitHTTP(ctx context.Context, url string) error {
	deadline := time.Now().Add(20 * time.Second)
	for {
		req, _ := http.NewRequestWithContext(ctx, "GET", url, nil)
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s did not come up: %v", url, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

var customers = []string{"cus_ada", "cus_bo", "cus_cy", "cus_dee", "cus_eli", "cus_fay", "cus_gus", "cus_hal"}
var reasons = []string{"arrived damaged", "wrong item", "never arrived", "changed my mind"}

// Run executes the chaos test and returns what it measured. An error means
// the harness itself could not run; invariant violations are in the report.
func Run(ctx context.Context, cfg Config) (*Report, error) {
	cfg.defaults()
	rng := rand.New(rand.NewSource(cfg.Seed))
	logf := func(format string, args ...any) { fmt.Fprintf(cfg.Out, format+"\n", args...) }
	rep := &Report{Platform: runtime.GOOS + "/" + runtime.GOARCH, StartedAt: time.Now().UTC(), Seed: cfg.Seed, Dedupe: !cfg.NoDedupe,
		Workers: cfg.Workers, SlotsPerWork: cfg.Slots, LeaseTTLMS: cfg.LeaseTTL.Milliseconds(), Violations: []invariants.Violation{}}

	// Fresh databases, so the result reflects this run only.
	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1e9)
	dsn, _ := pgutil.WithDatabase(cfg.BaseDSN, "rewind_chaos_"+suffix)
	fxDSN, _ := pgutil.WithDatabase(cfg.BaseDSN, "rewind_chaos_fx_"+suffix)
	for _, d := range []string{dsn, fxDSN} {
		if err := pgutil.RecreateDatabase(ctx, d); err != nil {
			return nil, fmt.Errorf("create database: %w", err)
		}
	}
	defer func() {
		for _, d := range []string{dsn, fxDSN} {
			_ = pgutil.DropDatabase(context.Background(), d)
		}
	}()
	store, err := pgstore.Open(ctx, dsn)
	if err != nil {
		return nil, err
	}
	defer store.Close()
	if err := store.Migrate(ctx); err != nil {
		return nil, err
	}

	sup := &supervisor.Supervisor{Binary: cfg.Binary, LogDir: cfg.LogDir}
	defer sup.StopAll()
	fxArgs := []string{"effectd", "--addr", cfg.EffectsAddr, "--dsn", fxDSN, "--latency", "5ms-40ms",
		"--fail-before", fmt.Sprint(cfg.EffectFailRate), "--fail-after", fmt.Sprint(cfg.EffectFailRate), "--fault-seed", fmt.Sprint(cfg.Seed), "--supervised"}
	if cfg.NoDedupe {
		fxArgs = append(fxArgs, "--no-dedupe")
	}
	if err := sup.Start("effectd", fxArgs...); err != nil {
		return nil, fmt.Errorf("start effectd: %w", err)
	}
	fxURL := "http://" + cfg.EffectsAddr
	if err := waitHTTP(ctx, fxURL+"/healthz"); err != nil {
		return nil, err
	}
	workerIDs := make([]string, cfg.Workers)
	for i := range workerIDs {
		workerIDs[i] = fmt.Sprintf("w%d", i+1)
		args := []string{"worker", "--id", workerIDs[i], "--dsn", dsn, "--effects-url", fxURL, "--slots", fmt.Sprint(cfg.Slots),
			"--lease-ttl", cfg.LeaseTTL.String(), "--heartbeat", (cfg.LeaseTTL / 5).String(), "--poll", "50ms",
			"--model-latency", "10ms-60ms", "--stall-rate", fmt.Sprint(cfg.StallRate), "--stall-for", (cfg.LeaseTTL * 2).String(), "--supervised"}
		if err := sup.Start(workerIDs[i], args...); err != nil {
			return nil, fmt.Errorf("start worker: %w", err)
		}
	}
	logf("chaos: %d workers x %d slots, %d runs, %d forks, lease ttl %s, dedupe=%v, seed %d", cfg.Workers, cfg.Slots, cfg.Runs, cfg.Forks, cfg.LeaseTTL, !cfg.NoDedupe, cfg.Seed)

	start := time.Now()
	var mu sync.Mutex
	var runIDs []string
	for i := 0; i < cfg.Runs; i++ {
		model := "careful"
		if rng.Intn(2) == 0 {
			model = "fast"
		}
		tk := agent.Ticket{Ticket: fmt.Sprintf("T-%d", 1000+i), Customer: customers[rng.Intn(len(customers))], OrderID: fmt.Sprintf("ord_%s_%d", suffix, i),
			Reason: reasons[rng.Intn(len(reasons))], RequestedCents: int64(1000 + rng.Intn(30000))}
		id := fmt.Sprintf("run-%04d", i)
		if _, err := store.CreateRun(ctx, core.NewRun{ID: id, Agent: "refund", Model: model, Seed: int64(rng.Intn(1000)), Input: core.MustJSON(tk)}); err != nil {
			return nil, err
		}
		runIDs = append(runIDs, id)
	}
	rep.RunsSubmitted = cfg.Runs

	cctx, stopChaos := context.WithCancel(ctx)
	defer stopChaos()
	var wg sync.WaitGroup

	// The terminator: picks a random worker and ends its process abruptly.
	killRng := rand.New(rand.NewSource(cfg.Seed + 1))
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-cctx.Done():
				return
			case <-time.After(between(killRng, cfg.KillEvery)):
			}
			id := workerIDs[killRng.Intn(len(workerIDs))]
			// What is the victim holding right now? Asked before the kill.
			var held int
			_ = store.Pool.QueryRow(cctx, `SELECT count(*) FROM runs WHERE status = 'running' AND lease_owner = $1 AND lease_expires_at > clock_timestamp()`, id).Scan(&held)
			if err := sup.Kill(id); err != nil {
				continue // already dead, waiting to restart
			}
			_ = store.RecordEvent(context.Background(), core.Event{Type: core.EvWorkerKilled, WorkerID: id, Data: core.MustJSON(map[string]any{"runs_held": held})})
			mu.Lock()
			rep.Kills++
			if held > 0 {
				rep.KillsInFlight++
				rep.RunsInterrupted += held
			}
			mu.Unlock()
			delay := between(killRng, cfg.Restart)
			wg.Add(1)
			go func() {
				defer wg.Done()
				select {
				case <-cctx.Done():
				case <-time.After(delay):
					_ = sup.Restart(id)
				}
			}()
		}
	}()

	// The forker: time travel under fire.
	forkRng := rand.New(rand.NewSource(cfg.Seed + 2))
	wg.Add(1)
	go func() {
		defer wg.Done()
		for n := 0; n < cfg.Forks; {
			select {
			case <-cctx.Done():
				return
			case <-time.After(time.Duration(20+forkRng.Intn(120)) * time.Millisecond):
			}
			mu.Lock()
			parentID := runIDs[forkRng.Intn(len(runIDs))]
			mu.Unlock()
			parent, err := store.GetRun(cctx, parentID)
			if err != nil || parent.NextSeq == 0 {
				continue
			}
			at := forkRng.Intn(parent.NextSeq + 1)
			if core.ValidateFork(parent, at) != nil {
				at = parent.NextSeq - 1
			}
			fr := core.ForkRequest{NewID: fmt.Sprintf("fork-%04d", n), ParentID: parentID, AtSeq: at}
			if forkRng.Intn(3) > 0 {
				fr.Model = "fast"
				if parent.Model == "fast" {
					fr.Model = "careful"
				}
			}
			if forkRng.Intn(3) == 0 {
				var tk agent.Ticket
				_ = json.Unmarshal(parent.Input, &tk)
				tk.OperatorOverride = "approve_full"
				fr.Input = core.MustJSON(tk)
			}
			if _, err := store.ForkRun(cctx, fr); err != nil {
				continue
			}
			mu.Lock()
			runIDs = append(runIDs, fr.NewID)
			rep.ForksCreated++
			mu.Unlock()
			n++
		}
	}()

	// Wait for every run, including forks still being created, to finish.
	deadline := time.Now().Add(cfg.Timeout)
	lastLog := time.Now()
	for {
		var open, total int
		if err := store.Pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status IN ('pending','running')), count(*) FROM runs`).Scan(&open, &total); err != nil {
			return nil, err
		}
		mu.Lock()
		forksDone := rep.ForksCreated >= cfg.Forks
		kills := rep.Kills
		mu.Unlock()
		if open == 0 && forksDone {
			break
		}
		if time.Since(lastLog) > 5*time.Second {
			logf("chaos: %d of %d runs still open, %d workers terminated so far", open, total, kills)
			lastLog = time.Now()
		}
		if time.Now().After(deadline) {
			logf("chaos: timed out with %d runs open", open)
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	stopChaos()
	wg.Wait()
	rep.DurationMS = time.Since(start).Milliseconds()
	// Stop the workers, then give in-flight effect requests a moment to land
	// before reading the effect service: a dead worker's last request may
	// still be in the service's hands.
	for _, id := range workerIDs {
		_ = sup.Kill(id)
	}
	time.Sleep(500 * time.Millisecond)

	world, err := Collect(ctx, store, &effects.Client{BaseURL: fxURL})
	if err != nil {
		return nil, err
	}
	Measure(ctx, store, world, rep)
	return rep, nil
}

// Collect reads the whole world out of Postgres and the effect service.
func Collect(ctx context.Context, store core.Store, fx *effects.Client) (invariants.World, error) {
	var w invariants.World
	var err error
	if w.Runs, err = store.ListRuns(ctx, core.ListOptions{}); err != nil {
		return w, err
	}
	w.Journals = map[string][]core.Entry{}
	for _, r := range w.Runs {
		if w.Journals[r.ID], err = store.Journal(ctx, r.ID); err != nil {
			return w, err
		}
	}
	if w.Local, err = store.LocalEffects(ctx, ""); err != nil {
		return w, err
	}
	if w.Effects, err = fx.List(ctx); err != nil {
		return w, err
	}
	return w, nil
}

// Measure checks the invariants and fills in the report's counters.
func Measure(ctx context.Context, store core.Store, w invariants.World, rep *Report) {
	for _, r := range w.Runs {
		switch r.Status {
		case core.StatusCompleted:
			rep.RunsCompleted++
		case core.StatusFailed:
			rep.RunsFailed++
		default:
			rep.RunsUnfinish++
		}
		for _, e := range w.Journals[r.ID] {
			if e.RunID != r.ID {
				continue
			}
			rep.JournalEntries++
			if e.Kind == core.KindTool {
				switch agent.EffectClassOf(e.Name) {
				case core.EffectExternal:
					rep.ExternalSteps++
				case core.EffectLocal:
					rep.LocalSteps++
				}
			}
		}
	}
	rep.LocalRows = len(w.Local)
	perKey := map[string]int{}
	for _, e := range w.Effects {
		rep.EffectRecords++
		rep.EffectDeliveries += e.Deliveries
		if e.Deliveries > 1 {
			rep.RedeliveriesAbsorbed += e.Deliveries - 1
			rep.KeysRedelivered++
		}
		perKey[e.Key]++
	}
	for _, n := range perKey {
		if n > 1 {
			rep.DuplicateEffects += n - 1
		}
	}
	events, _ := store.Events(ctx, "", 0, 0)
	for _, ev := range events {
		switch ev.Type {
		case core.EvLeaseAcquired:
			var d struct {
				Takeover bool `json:"takeover"`
			}
			_ = json.Unmarshal(ev.Data, &d)
			if d.Takeover {
				rep.Takeovers++
			}
		case core.EvFencedRejected:
			rep.FencedRejected++
		case core.EvWorkerStalled:
			rep.Stalls++
		case core.EvStepRetry:
			rep.StepRetries++
		}
	}
	rep.Violations = invariants.Check(w)
	if rep.Violations == nil {
		rep.Violations = []invariants.Violation{}
	}
	rep.ViolationCount = len(rep.Violations)
	rep.ByRule = map[string]int{}
	for _, v := range rep.Violations {
		rep.ByRule[v.Rule]++
	}
	// Keep the report readable when the negative control produces hundreds.
	if len(rep.Violations) > 25 {
		rep.Violations = rep.Violations[:25]
	}
}
