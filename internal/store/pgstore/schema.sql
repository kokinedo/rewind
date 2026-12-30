-- rewind engine schema. Applied idempotently by pgstore.Migrate.

CREATE TABLE IF NOT EXISTS runs (
	id               text PRIMARY KEY,
	agent            text NOT NULL,
	model            text NOT NULL,
	seed             bigint NOT NULL DEFAULT 0,
	input            jsonb NOT NULL,
	status           text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','running','completed','failed')),
	output           jsonb,
	error            text NOT NULL DEFAULT '',
	-- Fork lineage. A fork owns journal rows with seq >= fork_seq and reads
	-- rows with seq < fork_seq from its ancestors. Nothing is copied.
	parent_id        text REFERENCES runs (id),
	fork_seq         int NOT NULL DEFAULT 0,
	next_seq         int NOT NULL DEFAULT 0,
	-- Lease. fence increases on every acquisition and is checked by every write.
	lease_owner      text,
	lease_expires_at timestamptz,
	fence            bigint NOT NULL DEFAULT 0,
	created_at       timestamptz NOT NULL DEFAULT clock_timestamp(),
	updated_at       timestamptz NOT NULL DEFAULT clock_timestamp(),
	completed_at     timestamptz,
	ord              bigserial
);
CREATE INDEX IF NOT EXISTS runs_runnable ON runs (ord) WHERE status IN ('pending','running');

CREATE TABLE IF NOT EXISTS journal (
	run_id       text NOT NULL REFERENCES runs (id),
	seq          int NOT NULL,
	kind         text NOT NULL CHECK (kind IN ('model','tool')),
	name         text NOT NULL,
	request      jsonb NOT NULL,
	result       jsonb NOT NULL,
	idem_key     text NOT NULL DEFAULT '',
	worker_id    text NOT NULL,
	fence        bigint NOT NULL,
	committed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
	PRIMARY KEY (run_id, seq)
);

-- Rows written by "local" tools. They are inserted in the same transaction
-- as the journal row with the same (run_id, seq).
CREATE TABLE IF NOT EXISTS local_effects (
	run_id text NOT NULL,
	seq    int NOT NULL,
	idx    int NOT NULL,
	kind   text NOT NULL,
	data   jsonb NOT NULL,
	PRIMARY KEY (run_id, seq, idx),
	FOREIGN KEY (run_id, seq) REFERENCES journal (run_id, seq)
);

CREATE TABLE IF NOT EXISTS events (
	id        bigserial PRIMARY KEY,
	run_id    text NOT NULL DEFAULT '',
	seq       int NOT NULL DEFAULT 0,
	type      text NOT NULL,
	worker_id text NOT NULL DEFAULT '',
	fence     bigint NOT NULL DEFAULT 0,
	data      jsonb,
	at        timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS events_run ON events (run_id, id);

-- Journal rows are immutable. This trigger turns an accidental UPDATE or
-- DELETE into an error instead of silent history rewriting.
CREATE OR REPLACE FUNCTION rewind_journal_immutable() RETURNS trigger AS $$
BEGIN
	RAISE EXCEPTION 'journal rows are immutable';
END $$ LANGUAGE plpgsql;
DROP TRIGGER IF EXISTS journal_immutable ON journal;
CREATE TRIGGER journal_immutable BEFORE UPDATE OR DELETE ON journal
	FOR EACH ROW EXECUTE FUNCTION rewind_journal_immutable();
