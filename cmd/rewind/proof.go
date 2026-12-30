package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"runtime"
	"sort"
	"sync"
	"time"

	"github.com/kokinedo/rewind/internal/chaos"
	"github.com/kokinedo/rewind/internal/sim"
)

// simSummary is what `rewind sim --json` writes.
type simSummary struct {
	Platform    string         `json:"platform"`
	Bug         string         `json:"bug,omitempty"`
	FirstSeed   int64          `json:"first_seed"`
	Seeds       int            `json:"seeds"`
	FailedSeeds []int64        `json:"failed_seeds"`
	FirstFailed int64          `json:"first_failed_seed,omitempty"`
	ByRule      map[string]int `json:"failed_seeds_by_rule,omitempty"`
	ElapsedMS   int64          `json:"elapsed_ms"`
	Totals      sim.Stats      `json:"totals"`
}

func cmdSim(args []string) error {
	fs := flag.NewFlagSet("sim", flag.ContinueOnError)
	seeds := fs.Int("seeds", 1000, "number of seeds to run")
	start := fs.Int64("start", 1, "first seed")
	one := fs.Int64("seed", 0, "run exactly this seed (use with -v to print its trace)")
	verbose := fs.Bool("v", false, "print the full event trace (single seed only)")
	bug := fs.String("bug", "", "inject a bug: no-fencing, key-per-attempt, no-dedupe, non-atomic-local")
	parallel := fs.Int("parallel", runtime.NumCPU(), "simulations to run at once")
	out := fs.String("json", "", "write a JSON summary to this file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *one != 0 {
		opt := sim.Options{Seed: *one, Bug: sim.Bug(*bug)}
		if *verbose {
			opt.Trace = func(line string) { fmt.Println(line) }
		}
		r := sim.Run(opt)
		b, _ := json.MarshalIndent(r, "", "  ")
		fmt.Println(string(b))
		if r.Failed() {
			return fmt.Errorf("seed %d violated %d invariant(s)", r.Seed, len(r.Violations))
		}
		return nil
	}
	t0 := time.Now()
	results := make([]sim.Result, *seeds)
	var wg sync.WaitGroup
	sem := make(chan struct{}, max(*parallel, 1))
	for i := range results {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			results[i] = sim.Run(sim.Options{Seed: *start + int64(i), Bug: sim.Bug(*bug)})
		}(i)
	}
	wg.Wait()
	sum := simSummary{Platform: runtime.GOOS + "/" + runtime.GOARCH, Bug: *bug, FirstSeed: *start, Seeds: *seeds, FailedSeeds: []int64{}, ByRule: map[string]int{}}
	for _, r := range results {
		sum.Totals.Add(r.Stats)
		if r.Failed() {
			sum.FailedSeeds = append(sum.FailedSeeds, r.Seed)
			seen := map[string]bool{}
			for _, v := range r.Violations {
				if !seen[v.Rule] {
					seen[v.Rule] = true
					sum.ByRule[v.Rule]++
				}
			}
		}
	}
	sum.ElapsedMS = time.Since(t0).Milliseconds()
	if len(sum.FailedSeeds) > 0 {
		sum.FirstFailed = sum.FailedSeeds[0]
	}
	if *out != "" {
		b, _ := json.MarshalIndent(sum, "", "  ")
		if err := os.WriteFile(*out, append(b, '\n'), 0o644); err != nil {
			return err
		}
	}
	t := sum.Totals
	fmt.Printf("simulated %d seeds (%d..%d) in %s\n", *seeds, *start, *start+int64(*seeds)-1, time.Since(t0).Round(time.Millisecond))
	fmt.Printf("  runs %d (of which forks %d), journal entries %d, virtual time %s\n", t.Runs, t.Forks, t.EntriesCommitted, (time.Duration(t.VirtualMillis) * time.Millisecond).Round(time.Second))
	fmt.Printf("  faults: %d crashes, %d freezes, %d store faults (%d commit-then-error), %d model faults\n", t.Crashes, t.Freezes, t.StoreFaults, t.CommitThenError, t.ModelFaults)
	fmt.Printf("  effects: %d deliveries -> %d applied, %d deduplicated (%d lost requests, %d lost responses, %d+%d duplicate deliveries)\n",
		t.EffectDeliveries, t.EffectsApplied, t.EffectsDeduped, t.EffectLost, t.EffectRespLost, t.EffectDupNow, t.EffectDupLate)
	fmt.Printf("  leases: %d takeovers, %d stale writes attempted, %d rejected by the fence\n", t.Takeovers, t.StaleWrites, t.StaleWritesBlocked)
	if len(sum.FailedSeeds) == 0 {
		fmt.Println("  result: every invariant held on every seed")
		return nil
	}
	rules := make([]string, 0, len(sum.ByRule))
	for r := range sum.ByRule {
		rules = append(rules, fmt.Sprintf("%s (%d seeds)", r, sum.ByRule[r]))
	}
	sort.Strings(rules)
	fmt.Printf("  result: %d of %d seeds violated an invariant; first failing seed %d\n", len(sum.FailedSeeds), *seeds, sum.FirstFailed)
	fmt.Printf("  rules: %v\n", rules)
	flagBug := ""
	if *bug != "" {
		flagBug = " --bug " + *bug
	}
	fmt.Printf("  reproduce: rewind sim --seed %d%s -v\n", sum.FirstFailed, flagBug)
	if *bug != "" {
		return nil // a failure is the expected outcome when a bug is injected
	}
	return errors.New("simulation found invariant violations")
}

func cmdChaos(args []string) error {
	fs := flag.NewFlagSet("chaos", flag.ContinueOnError)
	cfg := chaos.Config{Binary: selfBinary(), Out: os.Stdout}
	fs.StringVar(&cfg.BaseDSN, "dsn", defaultDSN, "any database on the target server; fresh databases are created next to it")
	fs.StringVar(&cfg.EffectsAddr, "effects-addr", defaultFxAddr, "address for the effect service process")
	fs.IntVar(&cfg.Runs, "runs", 400, "runs to submit")
	fs.IntVar(&cfg.Forks, "forks", 40, "forks to create while the chaos is running")
	fs.IntVar(&cfg.Workers, "workers", 6, "worker processes")
	fs.IntVar(&cfg.Slots, "slots", 4, "concurrent runs per worker")
	fs.Int64Var(&cfg.Seed, "seed", time.Now().UnixNano()%100000, "seed for workload and kill schedule (the OS still schedules the processes, so this is not fully reproducible)")
	killEvery := fs.String("kill-every", "150ms-700ms", "interval between kills")
	restart := fs.String("restart-after", "100ms-1200ms", "delay before a killed worker restarts")
	fs.DurationVar(&cfg.LeaseTTL, "lease-ttl", 1500*time.Millisecond, "lease duration")
	fs.Float64Var(&cfg.StallRate, "stall-rate", 0.01, "per-commit probability a worker freezes past its lease")
	fs.Float64Var(&cfg.EffectFailRate, "effect-fail-rate", 0.03, "effect service fault probability (each of: fail before applying, fail after applying)")
	fs.BoolVar(&cfg.NoDedupe, "no-dedupe", false, "negative control: turn off deduplication in the effect service")
	fs.DurationVar(&cfg.Timeout, "timeout", 10*time.Minute, "give up after this long")
	fs.StringVar(&cfg.LogDir, "log-dir", "", "write process logs here")
	out := fs.String("json", "", "write the JSON report to this file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	var err error
	if cfg.KillEvery.Min, cfg.KillEvery.Max, err = parseSpan(*killEvery); err != nil {
		return err
	}
	if cfg.Restart.Min, cfg.Restart.Max, err = parseSpan(*restart); err != nil {
		return err
	}
	ctx, cancel := signalContext()
	defer cancel()
	rep, err := chaos.Run(ctx, cfg)
	if err != nil {
		return err
	}
	if *out != "" {
		b, _ := json.MarshalIndent(rep, "", "  ")
		if err := os.WriteFile(*out, append(b, '\n'), 0o644); err != nil {
			return err
		}
	}
	printChaos(rep)
	if rep.ViolationCount > 0 && !cfg.NoDedupe {
		return fmt.Errorf("%d invariant violation(s)", rep.ViolationCount)
	}
	return nil
}

func printChaos(r *chaos.Report) {
	fmt.Printf("\nchaos finished in %s on %s (dedupe=%v, seed %d)\n", (time.Duration(r.DurationMS) * time.Millisecond).Round(100*time.Millisecond), r.Platform, r.Dedupe, r.Seed)
	fmt.Printf("  runs: %d submitted + %d forks -> %d completed, %d failed, %d unfinished\n", r.RunsSubmitted, r.ForksCreated, r.RunsCompleted, r.RunsFailed, r.RunsUnfinish)
	fmt.Printf("  journal: %d entries (%d external tool steps, %d local tool steps)\n", r.JournalEntries, r.ExternalSteps, r.LocalSteps)
	fmt.Printf("  kills: %d worker processes killed, %d while holding a run, orphaning %d run leases\n", r.Kills, r.KillsInFlight, r.RunsInterrupted)
	fmt.Printf("  leases: %d takeovers, %d stalls, %d writes rejected by the fence\n", r.Takeovers, r.Stalls, r.FencedRejected)
	fmt.Printf("  effects: %d records from %d deliveries; %d redeliveries absorbed across %d keys; %d duplicate effects\n",
		r.EffectRecords, r.EffectDeliveries, r.RedeliveriesAbsorbed, r.KeysRedelivered, r.DuplicateEffects)
	fmt.Printf("  local effect rows: %d\n", r.LocalRows)
	if r.ViolationCount == 0 {
		fmt.Println("  result: every invariant held")
		return
	}
	fmt.Printf("  result: %d invariant violation(s): %v\n", r.ViolationCount, r.ByRule)
	for i, v := range r.Violations {
		if i == 5 {
			fmt.Printf("    … and %d more\n", r.ViolationCount-5)
			break
		}
		fmt.Println("   ", v)
	}
}

// contextWithTimeout is a small helper for commands with a deadline.
func contextWithTimeout(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}
