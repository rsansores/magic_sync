-- The sync engine: the server's side, version 6. A fingerprint of what each
-- replica was sent of each row.
--
-- Every message the relay records sets the fingerprint of each row it
-- carries; the rows recorded before have none, and the relay takes theirs a
-- batch at a time beside its passes, sending nothing (`sync.baseline`).

ALTER TABLE sync.held ADD COLUMN sent_hash BIGINT;

COMMENT ON COLUMN sync.held.sent_hash IS
    'FNV-1a, 64 bits, of the canonical form of the row as the engine sent it the replica: '
    'for a table that travels as JSON, the object without its null members, the rest by '
    'name, each value as sent; for any other, the bytes sent. NULL for a row sent before '
    'the engine kept it, until the baseline job takes it.';

-- The rows without a fingerprint, in the order the job goes over them: all
-- of them once, few or none once it is done.
CREATE INDEX held_unhashed ON sync.held (relation, row_key, replica_id) WHERE sent_hash IS NULL;

-- Where the job that fingerprints the rows sent before stands: one row. A
-- sweep goes over the rows without a fingerprint in the order of
-- held_unhashed, a batch per transaction, and moves on in the same one.
CREATE TABLE sync.baseline (
    id         INTEGER     PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    relation   TEXT,
    row_key    TEXT,
    replica_id UUID,
    total      BIGINT      NOT NULL,
    passed     BIGINT      NOT NULL DEFAULT 0,
    skipped    BIGINT      NOT NULL DEFAULT 0,
    hashed     BIGINT      NOT NULL DEFAULT 0,
    began_at   TIMESTAMPTZ,
    ended_at   TIMESTAMPTZ,
    missing    BIGINT
);
INSERT INTO sync.baseline (total) SELECT count(*) FROM sync.held;

COMMENT ON TABLE sync.baseline IS
    'Where the job that fingerprints the rows sent before sync.held.sent_hash stands: one row.';
COMMENT ON COLUMN sync.baseline.relation IS
    'The last row the sweep went past, with row_key and replica_id: it goes on after it. NULL '
    'before it begins.';
COMMENT ON COLUMN sync.baseline.total IS
    'Rows without a fingerprint when the sweep began.';
COMMENT ON COLUMN sync.baseline.passed IS
    'Rows without a fingerprint the sweep went past.';
COMMENT ON COLUMN sync.baseline.skipped IS
    'Of those, rows it could not fingerprint: gone from the server since, or of no audience '
    'it declares. The next sweep tries them again.';
COMMENT ON COLUMN sync.baseline.hashed IS
    'Rows the job fingerprinted, every sweep.';
COMMENT ON COLUMN sync.baseline.began_at IS
    'When the sweep began. NULL until it does.';
COMMENT ON COLUMN sync.baseline.ended_at IS
    'When the sweep went past the last row. NULL while it goes on.';
COMMENT ON COLUMN sync.baseline.missing IS
    'Rows without a fingerprint when the sweep ended. NULL while it goes on.';
