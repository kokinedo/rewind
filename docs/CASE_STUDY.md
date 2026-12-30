# rewind: a durable agent runtime with time travel

## The problem

An agent run is a loop: ask a model what to do, call a tool, repeat. Most agent code keeps that loop in the memory of one process. When the process dies halfway, the run is gone, and the dangerous part is that some of its side effects are not. If the agent had already issued a refund, restarting from the top issues it again.

I wanted to build the piece that makes this boring: a runtime where a run survives the death of whatever is executing it, where a tool's effect happens once, and where the recorded history is good enough to rewind and branch. I built it in Go on Postgres and spent most of the effort on proving it works.

## The design

Every step, model call or tool call, is a row in a journal. A step's result is used only after its row is committed. The journal is the run: a worker that picks up a run reads the journal and continues at the next sequence number. Nothing recorded is executed twice.

Workers claim runs with a lease. One statement selects a runnable row with `FOR UPDATE SKIP LOCKED`, sets an owner and an expiry, and increments a fence counter. A background heartbeat extends the lease. If the worker dies, the lease expires and another worker takes the run.

The engine reaches the outside world only through five interfaces: store, model, tool, clock and task spawner. That choice was made for testing, and it is the most valuable decision in the project.

## The hard parts

**Leases and fencing.** A lease by itself is not safe. A worker can be paused past its expiry, by a GC pause or a frozen VM, then wake up believing it still owns the run while another worker has taken over. So every write carries the fence it was leased under, and Postgres checks it in the same transaction that inserts the journal row: `UPDATE runs ... WHERE fence = $2 AND next_seq = $4`. Zero rows matched means the write is rejected. Lease expiry uses the database clock, so workers never compare clocks. The heartbeat cancels a worker that has lost its lease, but that is a courtesy. The fence is what makes it safe.

**Idempotency, stated honestly.** "Exactly once" is not something a sender can do alone. I ended up with three classes of tool. Pure tools need nothing. Tools that write to the same Postgres return the rows they want, and the store inserts them in the journal entry's transaction, which is exactly once with no caveats. Tools that call another system get at-least-once delivery under an idempotency key derived from the run ID and step number and nothing else, so every retry by any worker presents the same key. The receiver must deduplicate. I built the receiver too, a small payments and mail service with its own database, so that a duplicate would be visible.

**Fork semantics.** A fork is one new row pointing at a parent and a step. Reads resolve the lineage with a recursive query, so the prefix is shared and no journal rows are copied. Since rows are immutable, the parent can keep running. The part that needed care is what a fork does not do: it does not fork the world. A refund made in the shared prefix happened once. A refund the fork makes is a new, real refund under a new key. I wrote that down plainly in the guarantees document, because it is the first thing someone would get wrong.

**Simulation testing.** Because the engine only sees interfaces, I could run it inside a deterministic simulator in the style of FoundationDB and TigerBeetle. The clock is virtual, the store is in memory, and every task is a goroutine that runs only when a scheduler hands it the baton. One seeded random generator decides every interleaving and every fault: crash a worker between any two calls, freeze it past its lease, lose a request, lose a response after the write committed, deliver an effect twice, deliver it again twenty seconds later. A run is a pure function of its seed, so a failing seed replays exactly.

The simulator uses an in-memory store, so the same conformance suite runs against it and against the Postgres store. A separate chaos harness uses nothing simulated: real worker processes, real Postgres, killed at random with `os.Process.Kill`. Both check the same invariant package.

## Results

All numbers are measured and the raw reports are in the repository.

The simulator ran 100,000 seeds in under three minutes: 848,104 runs, 9 million journal entries, 712,845 injected crashes, 262,662 freezes. Workers attempted 53,868 writes under a stale fence and all 53,868 were rejected. 349,499 duplicate effect deliveries were absorbed. No seed violated an invariant.

The chaos test completed 1,650 runs while killing 214 worker processes, 165 of them mid-run. Postgres rejected 223 fenced writes. The effect service received 3,329 deliveries for 3,054 effects and applied each one once. Then I turned deduplication off in the effect service and ran it again: 307 duplicate effects. That control matters more to me than the clean run, because it shows the clean run was not luck.

The simulator found no bugs in the engine. I did not expect that and I do not have a better story to tell. So I tested the tester: four deliberately broken variants (no fencing, an unstable idempotency key, no dedupe, a non-atomic local write) are each caught, the rarest on 177 of 2,000 seeds.

## Limits

- Exactly once for external effects depends on the receiver deduplicating, forever. A real API with a 24 hour key window breaks that for runs stuck longer.
- A fork does not undo or isolate real side effects.
- The simulator's store is not Postgres. The conformance suite narrows that gap but does not close it.
- I built this without the race detector, because it needs cgo and my machine had none. The first CI run under `-race` failed: the supervisor's `StopAll` read `cmd.ProcessState` while another goroutine was still inside `cmd.Wait`. That is fixed, and the whole suite now passes under `-race`, but the worker processes that the chaos test spawns are not race builds.
- No Postgres failover, no network partitions, one machine, tested on Windows only.
- A step that fails transiently is retried forever. There is no dead letter state.
- One hard-coded agent, no authentication, no tenancy. The scripted models are scripts. A real model works through the local `claude` CLI, but I ran that once.

It is a study of the hard parts, with the evidence attached, and not a product.
