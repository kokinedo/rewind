package effects

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PGStorage is the effect service's own Postgres storage. It is a different
// database from the engine's; the two never share a transaction.
type PGStorage struct{ Pool *pgxpool.Pool }

const schema = `
CREATE TABLE IF NOT EXISTS effects (
	id           bigserial PRIMARY KEY,
	key          text NOT NULL,
	kind         text NOT NULL,
	payload      jsonb NOT NULL,
	payload_hash text NOT NULL,
	response     jsonb NOT NULL,
	created_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS effects_key ON effects (key);
-- The dedupe table. The primary key is what makes "at most one effect per
-- key" true under concurrency; everything else is bookkeeping.
CREATE TABLE IF NOT EXISTS idempotency_keys (
	key          text PRIMARY KEY,
	effect_id    bigint NOT NULL REFERENCES effects (id),
	payload_hash text NOT NULL,
	deliveries   int NOT NULL DEFAULT 1
);`

// Migrate creates the schema.
func (p *PGStorage) Migrate(ctx context.Context) error {
	_, err := p.Pool.Exec(ctx, schema)
	return err
}

// Reset deletes all effects. Used by tests and the chaos harness.
func (p *PGStorage) Reset(ctx context.Context) error {
	_, err := p.Pool.Exec(ctx, `TRUNCATE idempotency_keys, effects RESTART IDENTITY`)
	return err
}

func (p *PGStorage) Apply(ctx context.Context, rec Record, dedupe bool) (Record, bool, error) {
	tx, err := p.Pool.Begin(ctx)
	if err != nil {
		return Record{}, false, err
	}
	defer tx.Rollback(ctx)
	if dedupe {
		// Take the key first. A concurrent delivery of the same key blocks
		// here on the primary key until we commit or roll back, then sees
		// our row and takes the replay branch.
		var existing int64
		var hash string
		err := tx.QueryRow(ctx, `SELECT effect_id, payload_hash FROM idempotency_keys WHERE key = $1 FOR UPDATE`, rec.Key).Scan(&existing, &hash)
		if err == nil {
			return p.replay(ctx, tx, rec, existing, hash)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return Record{}, false, err
		}
	}
	err = tx.QueryRow(ctx, `INSERT INTO effects (key, kind, payload, payload_hash, response) VALUES ($1,$2,$3::jsonb,$4,$5::jsonb) RETURNING id, created_at`,
		rec.Key, rec.Kind, string(rec.Payload), rec.PayloadHash, string(rec.Response)).Scan(&rec.ID, &rec.CreatedAt)
	if err != nil {
		return Record{}, false, err
	}
	if dedupe {
		tag, err := tx.Exec(ctx, `INSERT INTO idempotency_keys (key, effect_id, payload_hash) VALUES ($1,$2,$3) ON CONFLICT (key) DO NOTHING`, rec.Key, rec.ID, rec.PayloadHash)
		if err != nil {
			return Record{}, false, err
		}
		if tag.RowsAffected() == 0 {
			// Lost the race: another delivery committed this key between our
			// SELECT and INSERT. Undo our effect row and replay theirs.
			if err := tx.Rollback(ctx); err != nil {
				return Record{}, false, err
			}
			tx2, err := p.Pool.Begin(ctx)
			if err != nil {
				return Record{}, false, err
			}
			defer tx2.Rollback(ctx)
			var existing int64
			var hash string
			if err := tx2.QueryRow(ctx, `SELECT effect_id, payload_hash FROM idempotency_keys WHERE key = $1 FOR UPDATE`, rec.Key).Scan(&existing, &hash); err != nil {
				return Record{}, false, fmt.Errorf("replay after lost race: %w", err)
			}
			return p.replay(ctx, tx2, rec, existing, hash)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return Record{}, false, err
	}
	return rec, false, nil
}

func (p *PGStorage) replay(ctx context.Context, tx pgx.Tx, rec Record, effectID int64, hash string) (Record, bool, error) {
	if hash != rec.PayloadHash {
		return Record{}, false, ErrKeyReuse
	}
	var out Record
	var payload, response string
	err := tx.QueryRow(ctx, `WITH bump AS (UPDATE idempotency_keys SET deliveries = deliveries + 1 WHERE key = $1 RETURNING deliveries)
		SELECT e.id, e.key, e.kind, e.payload::text, e.payload_hash, e.response::text, e.created_at, bump.deliveries FROM effects e, bump WHERE e.id = $2`,
		rec.Key, effectID).Scan(&out.ID, &out.Key, &out.Kind, &payload, &out.PayloadHash, &response, &out.CreatedAt, &out.Deliveries)
	if err != nil {
		return Record{}, false, err
	}
	out.Payload, out.Response = []byte(payload), []byte(response)
	if err := tx.Commit(ctx); err != nil {
		return Record{}, false, err
	}
	return out, true, nil
}

func (p *PGStorage) List(ctx context.Context) ([]Record, error) {
	rows, err := p.Pool.Query(ctx, `SELECT e.id, e.key, e.kind, e.payload::text, e.payload_hash, e.response::text, e.created_at, COALESCE(k.deliveries, 1)
		FROM effects e LEFT JOIN idempotency_keys k ON k.effect_id = e.id ORDER BY e.id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Record
	for rows.Next() {
		var r Record
		var payload, response string
		if err := rows.Scan(&r.ID, &r.Key, &r.Kind, &payload, &r.PayloadHash, &response, &r.CreatedAt, &r.Deliveries); err != nil {
			return nil, err
		}
		r.Payload, r.Response = []byte(payload), []byte(response)
		out = append(out, r)
	}
	return out, rows.Err()
}
