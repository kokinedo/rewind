# Results

Everything here was measured on one machine on 2026-12-29: Windows 11, amd64, 24 logical cores, Go 1.24.4, Postgres 16 (alpine) in Docker Desktop. The raw JSON reports are in `docs/results/`. Nothing below is estimated. Where something was not tested or is weak, it says so.

## 1. Deterministic simulation

Command: `rewind sim --seeds 100000 --start 1 --json docs/results/sim.json`

The simulator runs the real engine code against an in-memory store, a virtual clock and an in-process effect service, with one seeded PRNG deciding every scheduling choice and every fault. Each seed is a small world: 2 to 5 workers, 3 to 10 runs, 0 to 4 forks made while runs are in flight, and a fault intensity drawn from the seed.

| | |
|---|---|
| Seeds | 100,000 (1 to 100,000) |
| Wall time | 2 min 38 s |
| Virtual time simulated | 423 h |
| Runs executed | 848,104 (of which 198,182 forks) |
| Journal entries committed | 9,053,582 |
| Worker crashes injected | 712,845 |
| Worker freezes past the lease (zombies) | 262,662 |
| Store faults (request lost, or response lost after commit) | 1,998,344 |
| ... of which the write committed and the worker was told it failed | 136,899 |
| Model call failures | 221,790 |
| Effect requests lost before delivery | 114,723 |
| Effect responses lost after delivery | 105,138 |
| Effect requests delivered twice at once / again much later | 87,294 / 87,697 |
| Effect deliveries, applied / deduplicated | 1,853,384, 1,503,885 / 349,499 |
| Lease takeovers | 549,201 |
| Writes attempted with a stale fence | 53,868 |
| ... rejected | 53,868 |
| **Seeds with any invariant violation** | **0** |

Invariants checked on every seed (`internal/invariants`, plus four oracles inside the simulator): every run completes once faults stop; journals are contiguous and append-only; a fork's prefix is identical to its parent's; model and tool entries are structurally consistent; fences never go backwards; idempotency keys are exactly the derived ones; every external effect is applied exactly once with the payload and response the journal records; no orphan or duplicate effects; local effect rows match journal entries one to one; every scripted model decision can be re-derived from the journal prefix before it; total money refunded by the payment service equals what the journals say; no write from a stale lease is ever accepted; no worker executes a step below the journal length it resumed with.

Reproducibility: `TestSimulationIsDeterministic` runs 40 seeds twice each and requires identical trace hashes (a hash over every scheduling decision, every fault, and the final state). Any seed can be replayed with `rewind sim --seed N -v`.

### Does the simulator actually catch bugs?

A checker that never fails proves nothing, so the simulator can run four deliberately broken variants of the system. Command: `rewind sim --seeds 2000 --bug <name>` (reports in `docs/results/sim-bug-*.json`).

| Injected bug | Seeds that caught it (of 2,000) | First failing seed | Rules that fired |
|---|---|---|---|
| `no-fencing`: store accepts writes from stale leases | 177 | 30 | fenced-write-accepted (177), fence-monotonic (27) |
| `key-per-attempt`: idempotency key also depends on the worker | 2,000 | 1 | effect-exactly-once, effect-no-orphans (2,000 each); money-conserved (400) |
| `no-dedupe`: effect service does not deduplicate | 1,637 | 1 | effect-exactly-once, effect-no-duplicates (1,637 each); money-conserved (1,305) |
| `non-atomic-local`: local effect row written before, not with, the journal entry | 388 | 1 | local-exactly-once (388) |

Two honest notes on this table. `key-per-attempt` is caught on every seed for a boring reason: the key in the effect service no longer matches the key the journal expects, which the checker sees even when nothing went wrong. The number that shows real damage is the 400 seeds where money was actually refunded twice. And `no-fencing` is only caught on 9% of seeds, because it needs a zombie to wake up and write at the wrong moment. One seed is not a test; thousands are.

Separately, `internal/invariants` has a test that corrupts a healthy world in 18 specific ways and requires the matching rule to fire, and fails if any of the 13 rules has no such test.

### Bugs the simulator found during development

None in the engine. I would rather have a better story, but that is what happened: the engine passed the first time the simulator ran and has passed every seed since. My best explanation is that the engine was written crash-only from the start (on any uncertain error it drops all in-memory state and lets the run be leased again), which removes most of the places such bugs live. It is also possible the simulator is missing a class of fault I have not thought of.

What the simulator did do during development:

- It confirmed the four injected bugs above are detectable, which is the only evidence that its silence means something.
- One of its own oracles was wrong as first written. The "no re-execution" oracle tracked the resume point per worker; with two slots in one worker, a stale slot and a fresh slot can legitimately hold the same run at different fences, and the oracle would have blamed the stale one. I caught that by reading the code before the first run and keyed it per task, so it never fired falsely. Oracles need the same care as the code under test.

Problems found by other means, for completeness: a test fixture broke when I widened the range of order ages (my test's assumption, not an engine bug), and the SSE endpoint's "id greater than last seen" cursor could skip an event whose transaction committed late (found by review, fixed with a re-read window; no test forces that interleaving).

### What the simulator does not cover

- It runs against `memstore`, not Postgres. `internal/store/storetest` is one conformance suite that both stores must pass (12 cases, including concurrent acquire and an owner racing a zombie to commit the same step), but equivalence is tested, not proven. Postgres-specific behaviour is covered by the chaos test below.
- It does not exercise the `Fail` path (step limit, invalid model output) or permanent tool errors. Those have unit tests only.
- The model in the simulator is deterministic. Nondeterministic models are covered by argument (only journaled answers are used), not by simulation.
- The race detector was not run during development, because it needs cgo and the development machine has none. See the next section for what it found once it ran.

### Race detector

The first CI run (Linux, `go test -race`) failed with two data races, both the same bug in `internal/supervisor`, the package that starts and kills worker processes. `StopAll` killed the children and then polled `cmd.ProcessState` to see whether they had been reaped, while the goroutine that owns each child was writing that field inside `cmd.Wait`. The bug was in the supervisor itself, not in its tests. The tests `TestKillAndRestart` and `TestNoRestartWithoutPolicy` only exposed it by calling `StopAll`. Its practical effect was limited to shutdown: `StopAll` could return before or after a child was reaped based on an unsynchronized read.

The fix: each started process gets a channel that its waiting goroutine closes after `cmd.Wait` returns, and `StopAll` waits on those channels with a three second limit. Nothing outside the waiting goroutine reads `ProcessState` any more.

Reproduced and verified in a `golang:1.24` Linux container against the same Postgres:

| Command | Result |
|---|---|
| `go test -race -count=1 ./internal/supervisor` before the fix | 2 data races, 2 tests failed |
| `go test -race -count=30 ./internal/supervisor` after the fix | pass |
| `go test -race -count=1 ./...` after the fix, Postgres required, 300 simulator seeds, e2e and chaos included | all 9 test packages pass, 0 races reported |

Limits of this: the race detector only sees the interleavings that happen to occur, and it instruments the test binaries. The worker and effect-service processes that the e2e and chaos tests spawn are ordinary builds, so races inside a spawned worker would not be reported there. The same engine and store code does run under `-race` in the unit, conformance and simulator tests.

## 2. Chaos test with real processes

Command: `rewind chaos --runs 1500 --forks 150 --seed 42 --json docs/results/chaos.json`

Nothing simulated: 6 worker OS processes (4 slots each), Postgres 16, and the effect service as a seventh process with its own database, talking HTTP. The harness ends a random worker with `os.Process.Kill` (TerminateProcess on Windows) every 150 to 700 ms and restarts it 100 to 1200 ms later. Lease TTL is 1.5 s. Workers also freeze themselves for two lease lifetimes before 1% of commits, to manufacture zombie writers against real Postgres, and the effect service fails 3% of requests before applying them and 3% after.

| | |
|---|---|
| Duration | 119.9 s |
| Runs | 1,500 submitted + 150 forks created mid-flight = 1,650; all 1,650 completed |
| Journal entries | 18,271 (3,054 external tool steps, 2,289 local tool steps) |
| Worker processes killed | 214 |
| ... while holding at least one run | 165 (orphaning 698 run leases) |
| Lease takeovers | 1,042 |
| Worker freezes | 191 |
| Writes rejected by the fence, in Postgres | 223 |
| Effect records in the effect service | 3,054 |
| Effect deliveries received | 3,329 |
| Redeliveries absorbed by dedupe | 275, across 252 keys |
| **Duplicate effects** | **0** |
| Local effect rows | 2,289 (equal to the journaled local steps) |
| **Invariant violations** | **0** |

### Negative control

Command: same, plus `--no-dedupe` (`docs/results/chaos-no-dedupe.json`). The effect service applies every delivery.

| | |
|---|---|
| Duration | 171.6 s |
| Runs completed | 1,650 of 1,650 |
| Worker processes killed | 282 (199 while holding a run) |
| Effect records | 3,355 |
| **Duplicate effects** | **307** |
| Invariant violations | 557 (effect-exactly-once 278, effect-no-duplicates 278, money-conserved 1) |

The same chaos that produces zero duplicates with the idempotency protocol produces 307 without the receiver's half of it. That is the honest meaning of "exactly once" here: it is a property of the engine and the receiver together.

### Limits of the chaos test

- One machine, one Postgres, loopback networking. No network partitions, no Postgres restarts or failover, no disk faults.
- A killed process cannot keep running, so true zombies come only from the self-inflicted freezes.
- "Killed while holding a run" is measured by asking Postgres just before the kill. It does not say how many kills landed between an effect and its commit. `TestKillBetweenEffectAndCommit` forces exactly that case once, deterministically.
- The run is not reproducible from its seed: the seed fixes the workload and the kill schedule, but the OS schedules the processes.
- Windows only so far. The harness uses nothing Windows-specific and CI is set up to run a small version on Linux, but that has not executed.
- Sample size: I ran the 1,500-run configuration once with dedupe on, and smaller configurations (60 to 120 runs) about six times, including inside the test suite. No violation appeared with dedupe on. That is a statement about those runs.

## 3. Tests

`go vet ./...` is clean. `go test ./... -count=1` on this machine: 39 top-level tests and 74 subtests pass, 0 fail, 0 skipped, in about 2.5 minutes (most of it the real-process tests).

Notable ones:

- `TestResumeAfterCrashAtEveryStep`: crashes the worker at each of the 15 steps of a run in turn, and for tool steps both before and after the effect. The resumed journal must equal an uninterrupted run's, no journaled step may execute again, and a crash after an external effect must show as delivered twice, applied once.
- `TestKillBetweenEffectAndCommit` (real processes): refund applied, worker process killed before the commit, another process takes over under fence 2, re-sends under the same key, journals the original refund. Exactly one refund exists. Then a fork is made and the test checks it owns only the rows from its fork point on.
- `TestChaos` and `TestChaosWithoutDedupeProducesDuplicates`: small versions of section 2.

## 4. A run with a real model

`rewind run --model claude-cli` shells out to the local `claude` CLI for every decision. I ran it once end to end: 9 journal entries, 20 to 30 s per model call. The model looked up the order, checked policy and risk, then escalated the ticket without refunding anything (the amount is over the auto-approve limit and the customer is high risk). That is a defensible reading of the instructions and different from both scripted models. One run is an existence proof, not an evaluation. Killing and forking were not exercised with this provider.

## 5. The demo recording

`demo/recording.json` was produced by `rewind record-demo`: a real server supervising 3 worker processes, real Postgres, real effect service. The worker was killed through the admin API. Two things are adjusted for watchability and are stated in the recording's metadata: scripted model calls are slowed to 350 to 900 ms, and workers hold the `payments.refund` step open for 1.5 s between the effect and the commit so the kill lands inside that window. The recorder checks the recorded world against all 13 invariant rules and refuses to write the file if any fails.
