// Package core defines the data model and the interfaces the engine runs
// against. Nothing in this package does I/O. The engine, the Postgres store,
// the in-memory store and the deterministic simulator all meet here.
package core

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// RunStatus is the lifecycle state of a run.
type RunStatus string

const (
	StatusPending   RunStatus = "pending"   // created, never leased
	StatusRunning   RunStatus = "running"   // leased at least once, not finished
	StatusCompleted RunStatus = "completed" // terminal: the model returned a final answer
	StatusFailed    RunStatus = "failed"    // terminal: a non-retryable engine error
)

// Terminal reports whether no further steps will ever be appended.
func (s RunStatus) Terminal() bool { return s == StatusCompleted || s == StatusFailed }

// Run is one agent execution. A forked run has ParentID set and shares the
// parent's journal entries with seq < ForkSeq; it owns entries from ForkSeq on.
type Run struct {
	ID     string          `json:"id"`
	Agent  string          `json:"agent"`
	Model  string          `json:"model"`
	Seed   int64           `json:"seed"`
	Input  json.RawMessage `json:"input"`
	Status RunStatus       `json:"status"`
	Output json.RawMessage `json:"output,omitempty"`
	Error  string          `json:"error,omitempty"`

	ParentID string `json:"parent_id,omitempty"`
	ForkSeq  int    `json:"fork_seq"`
	// NextSeq is the sequence number of the next journal entry. It equals the
	// length of the lineage-resolved journal.
	NextSeq int `json:"next_seq"`

	LeaseOwner     string    `json:"lease_owner,omitempty"`
	LeaseExpiresAt time.Time `json:"lease_expires_at,omitempty"`
	// Fence is incremented every time the run is leased. Every write made on
	// behalf of a lease carries the fence the lease was granted with and is
	// rejected unless it is still the current one.
	Fence int64 `json:"fence"`

	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
}

// EntryKind distinguishes the two kinds of journaled step.
type EntryKind string

const (
	KindModel EntryKind = "model"
	KindTool  EntryKind = "tool"
)

// Entry is one committed step. Entries are immutable once written.
type Entry struct {
	// RunID is the run that executed and owns the entry. When a journal is
	// read through a fork, inherited entries keep the ancestor's RunID.
	RunID string    `json:"run_id"`
	Seq   int       `json:"seq"`
	Kind  EntryKind `json:"kind"`
	// Name is the model name for model entries and the tool name for tool entries.
	Name    string          `json:"name"`
	Request json.RawMessage `json:"request"`
	Result  json.RawMessage `json:"result"`
	// IdemKey is the idempotency key used for the tool call (tool entries only).
	IdemKey     string    `json:"idem_key,omitempty"`
	WorkerID    string    `json:"worker_id"`
	Fence       int64     `json:"fence"`
	CommittedAt time.Time `json:"committed_at"`
}

// Action is what a model decides to do next. Exactly one of Tool or Finish is set.
type Action struct {
	Thought string          `json:"thought,omitempty"`
	Tool    string          `json:"tool,omitempty"`
	Args    json.RawMessage `json:"args,omitempty"`
	Finish  bool            `json:"finish,omitempty"`
	Output  json.RawMessage `json:"output,omitempty"`
}

// Validate checks the structural rules of an action.
func (a Action) Validate() error {
	switch {
	case a.Finish && a.Tool != "":
		return errors.New("action sets both finish and tool")
	case !a.Finish && a.Tool == "":
		return errors.New("action sets neither finish nor tool")
	}
	return nil
}

// ModelRequestRecord is what is journaled as the request of a model entry.
type ModelRequestRecord struct {
	Model      string `json:"model"`
	HistoryLen int    `json:"history_len"`
	// InputDigest is a short hash of the run input the model saw. A fork with
	// a patched input shows a different digest from the fork point on.
	InputDigest string `json:"input_digest"`
}

// ToolRequestRecord is what is journaled as the request of a tool entry.
type ToolRequestRecord struct {
	Tool string          `json:"tool"`
	Args json.RawMessage `json:"args"`
}

// EffectClass says where a tool's side effect lands, which decides the
// guarantee it gets. See docs/GUARANTEES.md.
type EffectClass string

const (
	// EffectPure tools have no side effect. Re-execution is harmless.
	EffectPure EffectClass = "pure"
	// EffectLocal tools write rows in the same Postgres database as the
	// journal. The rows commit in the same transaction as the journal entry.
	EffectLocal EffectClass = "local"
	// EffectExternal tools call another system. Delivery is at least once;
	// the receiver deduplicates on the idempotency key.
	EffectExternal EffectClass = "external"
)

// LocalEffect is a row a tool wants written atomically with its journal entry.
type LocalEffect struct {
	Kind string          `json:"kind"`
	Data json.RawMessage `json:"data"`
}

// LocalEffectRow is a committed LocalEffect.
type LocalEffectRow struct {
	RunID string          `json:"run_id"`
	Seq   int             `json:"seq"`
	Idx   int             `json:"idx"`
	Kind  string          `json:"kind"`
	Data  json.RawMessage `json:"data"`
}

// Event is an observability record. Events are not the source of truth (the
// journal is); they exist so that humans and the demo can see what happened,
// including things the journal deliberately does not record, such as attempts
// that never committed.
type Event struct {
	ID       int64           `json:"id"`
	RunID    string          `json:"run_id,omitempty"`
	Seq      int             `json:"seq"`
	Type     string          `json:"type"`
	WorkerID string          `json:"worker_id,omitempty"`
	Fence    int64           `json:"fence,omitempty"`
	Data     json.RawMessage `json:"data,omitempty"`
	At       time.Time       `json:"at"`
}

// Event types.
const (
	EvRunCreated     = "run_created"
	EvRunForked      = "run_forked"
	EvLeaseAcquired  = "lease_acquired"
	EvLeaseReleased  = "lease_released"
	EvStepStarted    = "step_started"
	EvStepCommitted  = "step_committed"
	EvStepRetry      = "step_retry"
	EvEffectReplayed = "effect_deduplicated"
	EvFencedRejected = "fenced_write_rejected"
	EvRunCompleted   = "run_completed"
	EvRunFailed      = "run_failed"
	EvWorkerKilled   = "worker_killed"
	EvWorkerStarted  = "worker_started"
	EvWorkerStalled  = "worker_stalled"
)

// Lease is a worker's claim on a run. Fence is the token that makes the claim
// checkable by the store.
type Lease struct {
	RunID     string
	WorkerID  string
	Fence     int64
	ExpiresAt time.Time
}

// NewRun is the input to Store.CreateRun.
type NewRun struct {
	ID    string
	Agent string
	Model string
	Seed  int64
	Input json.RawMessage
}

// ForkRequest is the input to Store.ForkRun.
type ForkRequest struct {
	NewID    string
	ParentID string
	// AtSeq is the number of journal entries the child inherits. The child's
	// first own entry has seq == AtSeq. 0 <= AtSeq <= parent.NextSeq, except
	// that a completed parent cannot be forked after its final entry.
	AtSeq int
	// Model overrides the model for the child. Empty keeps the parent's.
	Model string
	// Seed overrides the seed. Nil keeps the parent's.
	Seed *int64
	// Input replaces the run input for the child. Nil keeps the parent's.
	// Recorded steps are not rewritten; the new input is what the model sees
	// from the fork point on.
	Input json.RawMessage
}

// Completion marks a run finished in the same transaction as its last entry.
type Completion struct {
	Output json.RawMessage
}

// ListOptions filters Store.ListRuns.
type ListOptions struct {
	Status RunStatus
	Limit  int
}

// Sentinel errors.
var (
	// ErrFenced means a write carried a fence that is no longer current: the
	// run was leased to someone else (or finished) since the writer's lease
	// was granted. The writer must stop working on the run.
	ErrFenced = errors.New("rewind: write rejected, lease fence is stale")
	// ErrLeaseLost is returned by Heartbeat when the lease is no longer held.
	ErrLeaseLost = errors.New("rewind: lease lost")
	ErrNotFound  = errors.New("rewind: not found")
	ErrConflict  = errors.New("rewind: conflict")
	ErrInvalid   = errors.New("rewind: invalid request")
)

// Store is the durable state the engine runs against. There are two
// implementations: pgstore (Postgres) and memstore (in-memory, used by the
// deterministic simulator). Both must pass internal/store/storetest.
//
// Lease times are decided by the store's own clock (Postgres now() in
// pgstore), never by the worker's, so worker clock skew cannot extend a lease.
type Store interface {
	CreateRun(ctx context.Context, nr NewRun) (Run, error)
	ForkRun(ctx context.Context, fr ForkRequest) (Run, error)
	GetRun(ctx context.Context, id string) (Run, error)
	ListRuns(ctx context.Context, opt ListOptions) ([]Run, error)
	// Journal returns the lineage-resolved journal: inherited entries from
	// ancestors followed by the run's own, ordered by seq, contiguous from 0.
	Journal(ctx context.Context, runID string) ([]Entry, error)
	// Events returns events for a run with ID > afterID, oldest first.
	// An empty runID returns events for all runs plus global events.
	Events(ctx context.Context, runID string, afterID int64, limit int) ([]Event, error)
	LocalEffects(ctx context.Context, runID string) ([]LocalEffectRow, error)

	// Acquire leases one runnable run (never leased, released, or with an
	// expired lease) and increments its fence. Returns (nil, nil) when
	// nothing is runnable.
	Acquire(ctx context.Context, workerID string, ttl time.Duration) (*Lease, error)
	// Heartbeat extends the lease. ErrLeaseLost if the fence is stale.
	Heartbeat(ctx context.Context, l Lease, ttl time.Duration) error
	// Release gives the lease up early. A stale lease is a silent no-op.
	Release(ctx context.Context, l Lease) error

	// Append commits one journal entry, its local effects and, if done is
	// non-nil, the run's completion, in a single atomic step. It fails with
	// ErrFenced unless l.Fence is the run's current fence and e.Seq is the
	// run's NextSeq.
	Append(ctx context.Context, l Lease, e Entry, local []LocalEffect, done *Completion) error
	// Fail marks the run failed. Fenced like Append.
	Fail(ctx context.Context, l Lease, reason string) error

	// RecordEvent appends an observability event. Never fenced.
	RecordEvent(ctx context.Context, ev Event) error
}

// ModelRequest is what a model sees: the run input and the journal so far.
type ModelRequest struct {
	RunID   string
	Seed    int64
	Input   json.RawMessage
	History []Entry
	Tools   []ToolSpec
}

// ToolSpec describes a tool to a model.
type ToolSpec struct {
	Name        string      `json:"name"`
	Description string      `json:"description"`
	Effect      EffectClass `json:"effect"`
	ArgsExample string      `json:"args_example"`
}

// Model decides the next action. Implementations may be nondeterministic;
// the engine only ever acts on the journaled result.
type Model interface {
	Name() string
	Next(ctx context.Context, req ModelRequest) (Action, error)
}

// ToolCall is one invocation of a tool.
type ToolCall struct {
	RunID string
	Seq   int
	// IdemKey is stable for (RunID, Seq): every attempt of this step, by any
	// worker, presents the same key.
	IdemKey string
	Args    json.RawMessage
	Input   json.RawMessage // the run input
}

// ToolResult is a tool's output plus rows to commit with the journal entry.
type ToolResult struct {
	Result json.RawMessage
	Local  []LocalEffect
	// Replayed is set by external tools when the receiver reported that it
	// had already applied this idempotency key and returned the original
	// response. It is observability only and is not journaled.
	Replayed bool
}

// Tool executes a step. A returned error means "unknown or transient": the
// engine retries with the same idempotency key. A permanent failure must be
// returned as a Result so it is journaled and the model can react to it.
type Tool interface {
	Spec() ToolSpec
	Execute(ctx context.Context, call ToolCall) (ToolResult, error)
}

// Clock abstracts time so the simulator can virtualise it.
type Clock interface {
	Now() time.Time
	// Sleep blocks for d or until ctx is done, returning ctx.Err() in that case.
	Sleep(ctx context.Context, d time.Duration) error
}

// Spawner starts a concurrent task. Production uses goroutines; the
// simulator registers the task with its cooperative scheduler.
type Spawner interface {
	Go(name string, fn func())
}

// IdemKey derives the idempotency key for the tool call at (runID, seq).
// It depends on nothing else: not the worker, not the attempt, not the fence.
func IdemKey(runID string, seq int) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("rewind/v1/%s/%d", runID, seq)))
	return "rw_" + hex.EncodeToString(sum[:12])
}

// Digest returns a short stable hash of b.
func Digest(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:6])
}

// MustJSON marshals v or panics. For values that cannot fail to marshal.
func MustJSON(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}
