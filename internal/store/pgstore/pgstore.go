// Package pgstore is the Postgres core.Store.
//
// The design leans on three Postgres properties:
//
//   - Row locks. Acquire takes its candidate with FOR UPDATE SKIP LOCKED so
//     concurrent workers never wait on, or double-lease, the same run.
//   - A fence column. Every write is "UPDATE runs ... WHERE id = $1 AND
//     fence = $2 AND ..." inside the transaction that inserts the journal
//     row. If the fence moved, zero rows match and the transaction is rolled
//     back. The check and the write are one atomic statement sequence under
//     the run's row lock, so there is no window between them.
//   - Transactions. A journal row, its local effect rows, the run's next_seq
//     bump and (for the last step) the run's completion commit together or
//     not at all.
//
// Lease expiry is judged with clock_timestamp() on the database server, so
// workers with skewed clocks cannot disagree about whether a lease is live.
package pgstore

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kokinedo/rewind/internal/core"
)

//go:embed schema.sql
var schema string

// Store is a core.Store backed by Postgres.
type Store struct{ Pool *pgxpool.Pool }

// Open connects to Postgres.
func Open(ctx context.Context, dsn string) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Store{Pool: pool}, nil
}

// Close releases the pool.
func (s *Store) Close() { s.Pool.Close() }

// Migrate applies the schema. Safe to call concurrently and repeatedly.
func (s *Store) Migrate(ctx context.Context) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	// Serialise concurrent migrations (several workers starting at once).
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(727394611)`); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, schema); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Reset deletes all data. For tests and the chaos harness.
func (s *Store) Reset(ctx context.Context) error {
	_, err := s.Pool.Exec(ctx, `TRUNCATE events, local_effects, journal, runs RESTART IDENTITY CASCADE`)
	return err
}

func jsonArg(b []byte) any {
	if b == nil {
		return nil
	}
	return string(b)
}

const runCols = `id, agent, model, seed, input::text, status, output::text, error, COALESCE(parent_id,''), fork_seq, next_seq,
	COALESCE(lease_owner,''), lease_expires_at, fence, created_at, updated_at, completed_at`

func scanRun(row pgx.Row) (core.Run, error) {
	var r core.Run
	var input string
	var output *string
	var leaseExp *time.Time
	err := row.Scan(&r.ID, &r.Agent, &r.Model, &r.Seed, &input, &r.Status, &output, &r.Error, &r.ParentID, &r.ForkSeq, &r.NextSeq,
		&r.LeaseOwner, &leaseExp, &r.Fence, &r.CreatedAt, &r.UpdatedAt, &r.CompletedAt)
	if err != nil {
		return r, err
	}
	r.Input = []byte(input)
	if output != nil {
		r.Output = []byte(*output)
	}
	if leaseExp != nil {
		r.LeaseExpiresAt = *leaseExp
	}
	return r, nil
}

func notFound(err error, what string) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: %s", core.ErrNotFound, what)
	}
	return err
}

func isUnique(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == "23505"
}

func (s *Store) CreateRun(ctx context.Context, nr core.NewRun) (core.Run, error) {
	if nr.ID == "" || nr.Model == "" {
		return core.Run{}, fmt.Errorf("%w: id and model are required", core.ErrInvalid)
	}
	if nr.Input == nil {
		nr.Input = []byte("null")
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return core.Run{}, err
	}
	defer tx.Rollback(ctx)
	r, err := scanRun(tx.QueryRow(ctx, `INSERT INTO runs (id, agent, model, seed, input) VALUES ($1,$2,$3,$4,$5::jsonb) RETURNING `+runCols,
		nr.ID, nr.Agent, nr.Model, nr.Seed, string(nr.Input)))
	if isUnique(err) {
		return core.Run{}, fmt.Errorf("%w: run %s exists", core.ErrConflict, nr.ID)
	}
	if err != nil {
		return core.Run{}, err
	}
	if err := event(ctx, tx, r.ID, 0, core.EvRunCreated, "", 0, map[string]any{"model": r.Model}); err != nil {
		return core.Run{}, err
	}
	return r, tx.Commit(ctx)
}

func (s *Store) ForkRun(ctx context.Context, fr core.ForkRequest) (core.Run, error) {
	if fr.NewID == "" {
		return core.Run{}, fmt.Errorf("%w: new id is required", core.ErrInvalid)
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return core.Run{}, err
	}
	defer tx.Rollback(ctx)
	// FOR SHARE holds the parent still while we read next_seq: an append to
	// the parent either committed before (and is counted) or waits for us.
	// Either way every entry below the fork point is committed and, because
	// journal rows are immutable, will never change.
	p, err := scanRun(tx.QueryRow(ctx, `SELECT `+runCols+` FROM runs WHERE id = $1 FOR SHARE`, fr.ParentID))
	if err != nil {
		return core.Run{}, notFound(err, "parent "+fr.ParentID)
	}
	if err := core.ValidateFork(p, fr.AtSeq); err != nil {
		return core.Run{}, err
	}
	model, seed, input := p.Model, p.Seed, []byte(p.Input)
	if fr.Model != "" {
		model = fr.Model
	}
	if fr.Seed != nil {
		seed = *fr.Seed
	}
	if fr.Input != nil {
		input = fr.Input
	}
	// The fork is one row. It inherits the prefix by reference.
	c, err := scanRun(tx.QueryRow(ctx, `INSERT INTO runs (id, agent, model, seed, input, parent_id, fork_seq, next_seq)
		VALUES ($1,$2,$3,$4,$5::jsonb,$6,$7,$7) RETURNING `+runCols, fr.NewID, p.Agent, model, seed, string(input), p.ID, fr.AtSeq))
	if isUnique(err) {
		return core.Run{}, fmt.Errorf("%w: run %s exists", core.ErrConflict, fr.NewID)
	}
	if err != nil {
		return core.Run{}, err
	}
	if err := event(ctx, tx, c.ID, fr.AtSeq, core.EvRunForked, "", 0, map[string]any{"parent_id": p.ID, "at_seq": fr.AtSeq, "model": c.Model}); err != nil {
		return core.Run{}, err
	}
	return c, tx.Commit(ctx)
}

func (s *Store) GetRun(ctx context.Context, id string) (core.Run, error) {
	r, err := scanRun(s.Pool.QueryRow(ctx, `SELECT `+runCols+` FROM runs WHERE id = $1`, id))
	return r, notFound(err, "run "+id)
}

func (s *Store) ListRuns(ctx context.Context, opt core.ListOptions) ([]core.Run, error) {
	limit := opt.Limit
	if limit <= 0 {
		limit = 1 << 30
	}
	rows, err := s.Pool.Query(ctx, `SELECT `+runCols+` FROM runs WHERE ($1 = '' OR status = $1) ORDER BY ord DESC LIMIT $2`, string(opt.Status), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []core.Run
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// journalSQL resolves a fork lineage in one query. The recursive CTE walks
// from the run to the root; each ancestor contributes only the rows below
// the lowest fork point seen on the way up (upto), and each run contributes
// only rows it owns (seq >= its own fork_seq).
const journalSQL = `
WITH RECURSIVE lineage AS (
	SELECT id, parent_id, fork_seq, 2147483647 AS upto FROM runs WHERE id = $1
	UNION ALL
	SELECT p.id, p.parent_id, p.fork_seq, LEAST(c.upto, c.fork_seq)
	FROM runs p JOIN lineage c ON p.id = c.parent_id
)
SELECT j.run_id, j.seq, j.kind, j.name, j.request::text, j.result::text, j.idem_key, j.worker_id, j.fence, j.committed_at
FROM journal j JOIN lineage l ON j.run_id = l.id
WHERE j.seq < l.upto
ORDER BY j.seq`

func (s *Store) Journal(ctx context.Context, runID string) ([]core.Entry, error) {
	var exists bool
	if err := s.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM runs WHERE id = $1)`, runID).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, fmt.Errorf("%w: run %s", core.ErrNotFound, runID)
	}
	rows, err := s.Pool.Query(ctx, journalSQL, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []core.Entry
	for rows.Next() {
		var e core.Entry
		var req, res string
		if err := rows.Scan(&e.RunID, &e.Seq, &e.Kind, &e.Name, &req, &res, &e.IdemKey, &e.WorkerID, &e.Fence, &e.CommittedAt); err != nil {
			return nil, err
		}
		e.Request, e.Result = []byte(req), []byte(res)
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *Store) Events(ctx context.Context, runID string, afterID int64, limit int) ([]core.Event, error) {
	if limit <= 0 {
		limit = 1 << 30
	}
	rows, err := s.Pool.Query(ctx, `SELECT id, run_id, seq, type, worker_id, fence, data::text, at FROM events
		WHERE id > $1 AND ($2 = '' OR run_id = $2) ORDER BY id LIMIT $3`, afterID, runID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []core.Event
	for rows.Next() {
		var e core.Event
		var data *string
		if err := rows.Scan(&e.ID, &e.RunID, &e.Seq, &e.Type, &e.WorkerID, &e.Fence, &data, &e.At); err != nil {
			return nil, err
		}
		if data != nil {
			e.Data = []byte(*data)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *Store) LocalEffects(ctx context.Context, runID string) ([]core.LocalEffectRow, error) {
	rows, err := s.Pool.Query(ctx, `SELECT run_id, seq, idx, kind, data::text FROM local_effects WHERE ($1 = '' OR run_id = $1) ORDER BY run_id, seq, idx`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []core.LocalEffectRow
	for rows.Next() {
		var r core.LocalEffectRow
		var data string
		if err := rows.Scan(&r.RunID, &r.Seq, &r.Idx, &r.Kind, &data); err != nil {
			return nil, err
		}
		r.Data = []byte(data)
		out = append(out, r)
	}
	return out, rows.Err()
}

func event(ctx context.Context, q interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}, runID string, seq int, typ, worker string, fence int64, data any) error {
	var raw any
	if data != nil {
		raw = string(core.MustJSON(data))
	}
	_, err := q.Exec(ctx, `INSERT INTO events (run_id, seq, type, worker_id, fence, data) VALUES ($1,$2,$3,$4,$5,$6::jsonb)`, runID, seq, typ, worker, fence, raw)
	return err
}

func (s *Store) Acquire(ctx context.Context, workerID string, ttl time.Duration) (*core.Lease, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	// SKIP LOCKED: a run another worker is acquiring or appending to right
	// now is passed over instead of waited on.
	var l core.Lease
	var prev string
	var nextSeq int
	err = tx.QueryRow(ctx, `
		WITH candidate AS (
			SELECT id, COALESCE(lease_owner,'') AS prev FROM runs
			WHERE status IN ('pending','running')
			  AND (lease_owner IS NULL OR lease_expires_at <= clock_timestamp())
			ORDER BY ord
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE runs r SET status = 'running', lease_owner = $1, fence = r.fence + 1,
			lease_expires_at = clock_timestamp() + make_interval(secs => $2), updated_at = clock_timestamp()
		FROM candidate c WHERE r.id = c.id
		RETURNING r.id, r.fence, r.lease_expires_at, c.prev, r.next_seq`,
		workerID, ttl.Seconds()).Scan(&l.RunID, &l.Fence, &l.ExpiresAt, &prev, &nextSeq)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	l.WorkerID = workerID
	if err := event(ctx, tx, l.RunID, nextSeq, core.EvLeaseAcquired, workerID, l.Fence, map[string]any{"previous_owner": prev, "takeover": prev != ""}); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &l, nil
}

func (s *Store) Heartbeat(ctx context.Context, l core.Lease, ttl time.Duration) error {
	tag, err := s.Pool.Exec(ctx, `UPDATE runs SET lease_expires_at = clock_timestamp() + make_interval(secs => $4)
		WHERE id = $1 AND fence = $2 AND lease_owner = $3 AND status = 'running'`, l.RunID, l.Fence, l.WorkerID, ttl.Seconds())
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return core.ErrLeaseLost
	}
	return nil
}

func (s *Store) Release(ctx context.Context, l core.Lease) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var nextSeq int
	err = tx.QueryRow(ctx, `UPDATE runs SET lease_owner = NULL, lease_expires_at = NULL
		WHERE id = $1 AND fence = $2 AND lease_owner = $3 AND status = 'running' RETURNING next_seq`, l.RunID, l.Fence, l.WorkerID).Scan(&nextSeq)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := event(ctx, tx, l.RunID, nextSeq, core.EvLeaseReleased, l.WorkerID, l.Fence, nil); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// fenced decides what to report when a guarded UPDATE matched no row. It
// runs after the failed transaction was rolled back.
func (s *Store) fenced(ctx context.Context, l core.Lease, seq int, op string) error {
	var fence int64
	var owner, status string
	var nextSeq int
	err := s.Pool.QueryRow(ctx, `SELECT fence, COALESCE(lease_owner,''), status, next_seq FROM runs WHERE id = $1`, l.RunID).Scan(&fence, &owner, &status, &nextSeq)
	if err != nil {
		return notFound(err, "run "+l.RunID)
	}
	if fence == l.Fence && owner == l.WorkerID && status == "running" {
		// The lease is fine; the sequence number was wrong. This happens
		// when a commit succeeded but its acknowledgement was lost and the
		// caller tried again.
		return fmt.Errorf("%w: %s seq %d, run is at %d", core.ErrConflict, op, seq, nextSeq)
	}
	if seq < 0 {
		seq = nextSeq
	}
	_ = event(ctx, s.Pool, l.RunID, seq, core.EvFencedRejected, l.WorkerID, l.Fence, map[string]any{"current_fence": fence, "op": op})
	return core.ErrFenced
}

func (s *Store) Append(ctx context.Context, l core.Lease, e core.Entry, local []core.LocalEffect, done *core.Completion) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	// The fence check. This UPDATE locks the run row; if the WHERE clause
	// does not match, nothing below happens.
	var tag pgconn.CommandTag
	if done == nil {
		tag, err = tx.Exec(ctx, `UPDATE runs SET next_seq = next_seq + 1, updated_at = clock_timestamp()
			WHERE id = $1 AND fence = $2 AND lease_owner = $3 AND status = 'running' AND next_seq = $4`, l.RunID, l.Fence, l.WorkerID, e.Seq)
	} else {
		out := done.Output
		if out == nil {
			out = []byte("null")
		}
		tag, err = tx.Exec(ctx, `UPDATE runs SET next_seq = next_seq + 1, updated_at = clock_timestamp(), status = 'completed',
			output = $5::jsonb, completed_at = clock_timestamp(), lease_owner = NULL, lease_expires_at = NULL
			WHERE id = $1 AND fence = $2 AND lease_owner = $3 AND status = 'running' AND next_seq = $4`, l.RunID, l.Fence, l.WorkerID, e.Seq, string(out))
	}
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		_ = tx.Rollback(ctx)
		return s.fenced(ctx, l, e.Seq, "append")
	}
	if _, err := tx.Exec(ctx, `INSERT INTO journal (run_id, seq, kind, name, request, result, idem_key, worker_id, fence)
		VALUES ($1,$2,$3,$4,$5::jsonb,$6::jsonb,$7,$8,$9)`,
		l.RunID, e.Seq, string(e.Kind), e.Name, jsonArg(e.Request), jsonArg(e.Result), e.IdemKey, l.WorkerID, l.Fence); err != nil {
		return err
	}
	for i, le := range local {
		if _, err := tx.Exec(ctx, `INSERT INTO local_effects (run_id, seq, idx, kind, data) VALUES ($1,$2,$3,$4,$5::jsonb)`,
			l.RunID, e.Seq, i, le.Kind, jsonArg(le.Data)); err != nil {
			return err
		}
	}
	if err := event(ctx, tx, l.RunID, e.Seq, core.EvStepCommitted, l.WorkerID, l.Fence, map[string]any{"kind": e.Kind, "name": e.Name}); err != nil {
		return err
	}
	if done != nil {
		if err := event(ctx, tx, l.RunID, e.Seq, core.EvRunCompleted, l.WorkerID, l.Fence, nil); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (s *Store) Fail(ctx context.Context, l core.Lease, reason string) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var nextSeq int
	err = tx.QueryRow(ctx, `UPDATE runs SET status = 'failed', error = $4, completed_at = clock_timestamp(), updated_at = clock_timestamp(),
		lease_owner = NULL, lease_expires_at = NULL
		WHERE id = $1 AND fence = $2 AND lease_owner = $3 AND status = 'running' RETURNING next_seq`, l.RunID, l.Fence, l.WorkerID, reason).Scan(&nextSeq)
	if errors.Is(err, pgx.ErrNoRows) {
		_ = tx.Rollback(ctx)
		return s.fenced(ctx, l, -1, "fail")
	}
	if err != nil {
		return err
	}
	if err := event(ctx, tx, l.RunID, nextSeq, core.EvRunFailed, l.WorkerID, l.Fence, map[string]any{"error": reason}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Store) RecordEvent(ctx context.Context, ev core.Event) error {
	var raw any
	if ev.Data != nil {
		raw = string(ev.Data)
	}
	_, err := s.Pool.Exec(ctx, `INSERT INTO events (run_id, seq, type, worker_id, fence, data) VALUES ($1,$2,$3,$4,$5,$6::jsonb)`,
		ev.RunID, ev.Seq, ev.Type, ev.WorkerID, ev.Fence, raw)
	return err
}

var _ core.Store = (*Store)(nil)
