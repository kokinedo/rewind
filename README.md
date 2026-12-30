# rewind

A durable agent runtime with time travel, in Go on Postgres.

An agent run is a loop of model calls and tool calls. rewind journals every step in Postgres before its result is used, so a run survives the death of the worker executing it: another worker leases the run and continues from the journal without repeating completed steps. Because the journal is the run, any run can be inspected step by step, forked at any step into a new run that shares the history up to that point, and continued from there with a different model or a changed input.

- **Durable execution.** Leases with `FOR UPDATE SKIP LOCKED`, heartbeats, expiry, and fencing tokens checked by Postgres on every write, so a stale worker cannot commit.
- **Exactly-once effects, stated honestly.** Effects in the same Postgres commit atomically with the journal entry. Effects on external systems are delivered at least once under a stable idempotency key and deduplicated by the receiver. [docs/GUARANTEES.md](docs/GUARANTEES.md) says exactly which applies where.
- **Time travel.** Forks are copy-on-write: one new row, no journal rows copied.
- **Proof.** A deterministic simulator runs the real engine under injected crashes, freezes, lost and duplicated messages; a chaos harness kills real worker processes against real Postgres. Both check the same invariants. Measured results are in [docs/RESULTS.md](docs/RESULTS.md).

The write-up is in [docs/CASE_STUDY.md](docs/CASE_STUDY.md).

## Quick start

Requirements: Go 1.24+, Docker.

```sh
docker compose up -d --wait        # Postgres 16 on localhost:5441
go build -o bin/rewind ./cmd/rewind   # on Windows: -o bin/rewind.exe
bin/rewind dev                     # effect service :8111, API :8101, 3 workers
```

In another terminal:

```sh
bin/rewind run --model careful --wait   # prints the run ID, then streams its events
bin/rewind get <run>                    # the journal, step by step
bin/rewind fork <run> --at 6 --model fast --wait
bin/rewind get <fork>                   # steps 0-5 are marked ^ (inherited), 6+ are new
bin/rewind verify <fork>                # re-derive every recorded decision from the journal
```

Kill a worker in the middle of a run and watch another take over:

```sh
bin/rewind run --model careful          # note the run ID
bin/rewind workers
bin/rewind kill w1                      # whichever worker holds the run; `get` shows the WORKER column
bin/rewind watch <run>                  # worker_killed, then lease_acquired with takeover=true and fence 2
```

No API key is needed. The default models are two deterministic scripted models, `careful` and `fast`, which handle the same refund ticket differently. To use a real LLM through the locally installed `claude` CLI (it uses your existing login):

```sh
bin/rewind run --model claude-cli --wait
```

## The demo agent

A customer asks for $184.00 back for a damaged order. The agent has seven tools:

| Tool | Effect class | What it does |
|---|---|---|
| `orders.lookup`, `policy.check`, `risk.score` | pure | read-only |
| `ledger.post`, `ticket.update` | local | rows in the same Postgres, committed with the journal entry |
| `payments.refund`, `email.send` | external | HTTP calls to `effectd`, a separate service with its own database |

`careful` checks policy and risk, refunds the $100.00 it may auto-approve, and escalates the remaining $84.00. `fast` looks up the order and refunds everything. Fork a `careful` run onto `fast` and the outcome changes from the fork point on.

## Proof

```sh
go test ./...                              # unit, store conformance (memory and Postgres), simulator, real-process e2e and chaos
bin/rewind sim --seeds 10000               # deterministic simulation
bin/rewind sim --seed 30 --bug no-fencing -v   # replay one seed, with a bug injected, and print its trace
bin/rewind chaos --runs 400                # kill real worker processes against real Postgres
bin/rewind chaos --runs 400 --no-dedupe    # negative control: duplicates appear
```

Tests that need Postgres skip when it is not reachable, unless `REWIND_REQUIRE_PG=1` (CI sets it). `go test -short ./...` skips the chaos tests.

## HTTP API

| | |
|---|---|
| `POST /v1/runs` | start a run: `{"model":"careful","seed":1,"input":{...}}` |
| `GET /v1/runs` | list (`?status=`, `?limit=`) |
| `GET /v1/runs/{id}` | run, lineage-resolved journal, events, local effects, forks (`?upto=N` shows the run as of step N) |
| `POST /v1/runs/{id}/fork` | `{"at_seq":6,"model":"fast","input":{...}}` |
| `GET /v1/runs/{id}/events` | server-sent events, resumable with `Last-Event-ID` |
| `GET /v1/runs/{id}/verify` | replay the journal without executing and check it is self-consistent |
| `GET /v1/workers` | supervised workers |
| `POST /v1/admin/workers/{id}/kill` | kill a worker process, no cleanup |

There is no authentication. The admin endpoint exists for the demo. Do not expose this server.

## The static demo

`demo/` is a self-contained page (no build step, no network requests) that replays a recording of real runs: an original run in which a worker is killed between "refund applied" and "step journaled", and three forks of it.

```sh
cd demo && python -m http.server 8765     # or open demo/index.html directly
bin/rewind record-demo --out demo         # make a fresh recording (needs Postgres)
```

## Layout

```
cmd/rewind            the binary: services, client CLI, sim, chaos, record-demo
internal/core         types and the interfaces the engine runs against (Store, Model, Tool, Clock, Spawner)
internal/engine       the engine: lease, heartbeat, execute, journal, resume
internal/store        pgstore (Postgres), memstore (simulator), storetest (one conformance suite for both)
internal/effects      the external effect service: dedupe, Postgres storage, HTTP server and client
internal/agent        the refund agent: tools, scripted models, claude CLI model
internal/invariants   the definition of "correct", shared by the simulator and the chaos harness
internal/sim          deterministic simulator
internal/chaos        real-process chaos harness
internal/supervisor   start, kill and restart child processes
internal/api          HTTP API and SSE
internal/e2e          tests that run the compiled binary as separate processes
demo/                 static replay bundle
docs/                 case study, guarantees, results
```

## Limits

Read [docs/GUARANTEES.md](docs/GUARANTEES.md) before trusting this with anything. The short list: exactly-once for external effects depends on the receiver deduplicating; a fork does not undo or isolate real-world side effects; there is no auth, no multi-tenancy, no dead-letter state, and one hard-coded agent. It is a study of the hard parts of a durable runtime, not a product.
