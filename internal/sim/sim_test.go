package sim

import (
	"os"
	"runtime"
	"strconv"
	"sync"
	"testing"
)

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}
	return def
}

// RunSeeds runs seeds [start, start+n) in parallel and returns the results
// in seed order.
func runSeeds(start int64, n int, bug Bug) []Result {
	out := make([]Result, n)
	var wg sync.WaitGroup
	sem := make(chan struct{}, runtime.NumCPU())
	for i := 0; i < n; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			out[i] = Run(Options{Seed: start + int64(i), Bug: bug})
		}(i)
	}
	wg.Wait()
	return out
}

// TestSimulation runs the simulator over many seeds and requires every
// invariant to hold on every one. REWIND_SIM_SEEDS overrides the count.
func TestSimulation(t *testing.T) {
	n := envInt("REWIND_SIM_SEEDS", 300)
	if testing.Short() {
		n = 50
	}
	var total Stats
	for _, r := range runSeeds(1, n, BugNone) {
		total.Add(r.Stats)
		if r.Failed() {
			t.Errorf("seed %d: %d violation(s), first: %s (reproduce: go run ./cmd/rewind sim -seed %d -v)", r.Seed, len(r.Violations), r.Violations[0], r.Seed)
		}
	}
	t.Logf("%d seeds: %+v", n, total)
	// The faults must actually have been exercised, or the test proves nothing.
	if total.Crashes == 0 || total.Freezes == 0 || total.StaleWritesBlocked == 0 || total.EffectsDeduped == 0 || total.CommitThenError == 0 || total.Forks == 0 {
		t.Errorf("fault coverage is missing a category: %+v", total)
	}
}

// TestSimulationIsDeterministic checks the core claim that makes failures
// reproducible: the same seed yields the same trace, bit for bit.
func TestSimulationIsDeterministic(t *testing.T) {
	for seed := int64(1); seed <= 40; seed++ {
		a, b := Run(Options{Seed: seed}), Run(Options{Seed: seed})
		if a.TraceHash != b.TraceHash {
			t.Fatalf("seed %d: trace hash differs between two runs: %s vs %s", seed, a.TraceHash, b.TraceHash)
		}
	}
	if a, b := Run(Options{Seed: 1}), Run(Options{Seed: 2}); a.TraceHash == b.TraceHash {
		t.Fatal("different seeds produced the same trace")
	}
}

// TestSimulatorCatchesInjectedBugs is the simulator's own test: for each
// deliberately broken variant of the system it must report a violation
// within a bounded number of seeds.
func TestSimulatorCatchesInjectedBugs(t *testing.T) {
	for _, bug := range Bugs {
		t.Run(string(bug), func(t *testing.T) {
			const budget = 400
			failed, first := 0, int64(0)
			rules := map[string]int{}
			for _, r := range runSeeds(1, budget, bug) {
				if r.Failed() {
					failed++
					if first == 0 {
						first = r.Seed
					}
					seen := map[string]bool{}
					for _, v := range r.Violations {
						if !seen[v.Rule] {
							seen[v.Rule] = true
							rules[v.Rule]++
						}
					}
				}
			}
			if failed == 0 {
				t.Fatalf("bug %q was not detected in %d seeds", bug, budget)
			}
			t.Logf("bug %q: detected by %d of %d seeds, first failing seed %d, rules: %v", bug, failed, budget, first, rules)
		})
	}
}
