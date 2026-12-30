# Guarantees

What rewind promises, where each promise comes from, and where it stops.

## The short version

| Thing | Guarantee | Mechanism |
|---|---|---|
| Journal entry | Written exactly once per (run, seq), immutable afterwards | Primary key, fence check and `next_seq` check in one transaction; immutability trigger |
| Model call | Executed at least once per step; exactly one result is ever used | Result is only acted on after it is journaled |
| Pure tool | Executed at least once per step | Nothing to protect |
| Local tool (same Postgres) | Effect applied exactly once | Effect rows commit in the same transaction as the journal entry |
| External tool | Delivered at least once, applied exactly once **if the receiver deduplicates on the idempotency key** | Stable key derived from (run, seq); receiver-side dedupe |
| Stale worker | Cannot commit anything | Fencing token checked by Postgres on every write |
| Fork | Shares the parent's prefix by reference; the prefix is never re-executed | Lineage read with a recursive CTE; journal rows are immutable |

"Exactly once" is never a property of delivery. A request can always be sent, applied, and have its acknowledgement lost, and the sender cannot tell that apart from the request being lost. What rewind gives is exactly-once *effect*: at-least-once delivery plus something that makes the repeat harmless.

## Leases and fencing

A worker leases a run with one statement: pick a runnable row `FOR UPDATE SKIP LOCKED`, set `lease_owner`, set `lease_expires_at`, and increment `fence`. The lease it gets back carries that fence.

Every write the worker makes afterwards starts with

```sql
UPDATE runs SET next_seq = next_seq + 1, ...
WHERE id = $run AND fence = $fence AND lease_owner = $worker
  AND status = 'running' AND next_seq = $seq
```

inside the transaction that inserts the journal row. If the lease was taken over in the meantime the fence has moved, zero rows match, and the transaction is rolled back. The check and the write happen under the run's row lock, so there is no gap between them for a takeover to slip into.

Consequences:

- A worker that was paused past its lease (GC, VM freeze, a slow network call) and then wakes up cannot commit. It finds out when its next write is rejected with `ErrFenced`.
- Heartbeats cancel the worker's context when they notice the lease is gone. That is a courtesy that saves work. Safety does not depend on it.
- Lease expiry is judged by `clock_timestamp()` on the Postgres server. Worker clocks are never compared, so clock skew between workers cannot make two of them believe they hold the same lease. (A worker's local clock only decides when it sends heartbeats.)
- A lease that has expired but has not been taken by anyone is still valid for writing. That is deliberate: the fence, not the timestamp, is what protects the run.

What fencing does not cover: the external system. A zombie worker can still send a request to the payment service after losing its lease. That request carries the same idempotency key as the legitimate one, with the same arguments (both read them from the same immutable journal entry), so the receiver deduplicates it. See below.

## Idempotency keys

```
key = "rw_" + hex(sha256("rewind/v1/" + run_id + "/" + seq))[:24]
```

The key depends on the run and the step and nothing else: not the worker, not the attempt number, not the fence. Every attempt at step 7 of a run, by any worker, presents the same key.

The arguments are stable too. A tool step's arguments come from the journaled model entry before it, which is immutable. So "same key" always means "same request", and the effect service treats a key reused with a different payload as an error (409).

## Local effects

Tools that write to the same Postgres (`ledger.post`, `ticket.update`) do not write anything themselves. They return the rows they want written, and the store inserts them in the same transaction as the journal entry. A crash before commit leaves neither; a crash after commit leaves both. There is no window.

This is the only place where rewind can claim exactly-once without help from anyone else.

## External effects

Tools that call another system (`payments.refund`, `email.send`) go through an `Idempotency-Key` header. The protocol:

1. The engine calls the tool. The tool sends the request with the key.
2. If the call returns a result, the engine journals it.
3. If the call fails, times out, or the worker dies anywhere before the journal commit, the step is not in the journal, so the next attempt (possibly by another worker) repeats step 1 with the same key.
4. The receiver, on seeing a key it has already applied, returns the response it stored the first time and does not apply again.

So the journaled result is always the receiver's original response, no matter which attempt journaled it.

**The limit:** step 4 is the receiver's job. If the external system does not deduplicate on the key, rewind's delivery is at-least-once and duplicates will happen. The chaos test has a negative control that turns dedupe off in the effect service and counts the duplicates that appear (see RESULTS.md). Real APIs that support idempotency keys (Stripe and most payment processors) fit this protocol. APIs that do not need a different approach (check-then-act, or a transactional outbox the receiver polls), which rewind does not implement.

A second limit: dedupe windows. The demo effect service remembers keys forever. A real one may expire them after a day. A run that stays stuck longer than the receiver's window and then retries could apply twice.

## Model calls

A model call is not idempotent and rewind does not pretend it is. If a worker dies after the model answered but before the answer was journaled, the next worker asks again and may get a different answer. That is fine: only the journaled answer is ever acted on, and exactly one answer per step gets journaled. The cost is a wasted model call.

## Forks

A fork is one new row in `runs` with `parent_id` and `fork_seq`. It owns journal rows with `seq >= fork_seq`. Reads resolve the lineage: the fork's own rows, plus each ancestor's rows below the fork point leading to it. No journal rows are copied.

What holds:

- The inherited prefix is identical to the parent's journal up to the fork point, forever, because journal rows are immutable (enforced by a trigger as well as by the code).
- Inherited steps are never executed again. The engine starts at `len(journal)`.
- The parent is unaffected. It can keep running after being forked; the fork does not see entries the parent writes later.
- Steps the fork executes are new steps with new idempotency keys, derived from the fork's run ID.

What does not hold, and cannot:

- **A fork does not fork the world.** Effects made by the shared prefix happened once and are shared. Effects the parent made *after* the fork point are not undone for the fork. If the parent refunded $100 at step 7 and you fork at step 6 onto a model that refunds $184, the payment service now has both refunds. Forking is a tool for debugging, evaluation and what-if analysis; pointing a fork at production side effects is a decision, not a free action.
- Replaying recorded steps is deterministic because nothing is executed. Steps after the fork point are new executions and are as deterministic as the model is.
- A fork may change the model and the input. The recorded prefix was produced under the old ones and is not rewritten. If the last inherited entry is a model decision to call a tool, the fork executes that tool call as decided by the old model.

## What is not guaranteed

- **Liveness under permanent failure.** A step whose tool or model keeps failing with a transient error is retried forever (the run is released and leased again). There is no dead-letter state and no backoff beyond the poll interval. A model that keeps returning invalid actions fails the run after a bounded number of attempts.
- **Fairness or ordering between runs.** Runs are leased oldest first, with `SKIP LOCKED`. That is all.
- **Exactly-once events.** The `events` table is for observability. `step_started` events are best effort and are not fenced.
- **Byzantine anything.** Workers are trusted to follow the protocol. The fence protects against stale workers, not malicious ones.
- **Postgres failover.** rewind assumes a single Postgres that does not lose committed transactions. Failover to an asynchronous replica that is missing the last commits would break the journal's guarantees like it would for any other application.
