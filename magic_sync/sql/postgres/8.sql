-- The sync engine: the server's side, version 8. Marks, and the life of a
-- replica.
--
-- A mark is a snapshot of the server's transactions: what changed after it
-- is what a transaction it did not see wrote, whatever the clock said and
-- in whatever order the notes were numbered. A replica held at a mark, or
-- suspended at one, is sent nothing, and the notes of its partition written
-- after the mark are kept for it, however long it waits: nothing lets go of
-- them but the replica sent to again, or forgotten.

-- The transaction that wrote each note. The notes written before this step
-- take '3', the first transaction id there is: every one of them committed
-- before it, and so before any mark.
ALTER TABLE sync.notes ADD COLUMN xact xid8 NOT NULL DEFAULT '3';
ALTER TABLE sync.notes ALTER COLUMN xact SET DEFAULT pg_current_xact_id();

COMMENT ON COLUMN sync.notes.xact IS
    'The transaction that wrote the note: it changed after a mark when that transaction is not '
    'visible in the mark''s snapshot. Read only against marks of the cluster that wrote it '
    '(sync.marks.noted).';

CREATE TABLE sync.marks (
    id       BIGSERIAL   PRIMARY KEY,
    snapshot pg_snapshot NOT NULL,
    noted    BIGINT      NOT NULL,
    xact     xid8,
    taken_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMENT ON TABLE sync.marks IS
    'Points in the server''s history, each a snapshot of its transactions: a note changed after '
    'a mark when it is numbered past noted, or written by a transaction the snapshot does not '
    'see, or by the one that took it. Never by the clock: a transaction that began before a '
    'mark and committed after it changed after it. Kept while a replica is held or suspended '
    'at it, and for prune_after since it was taken.';
COMMENT ON COLUMN sync.marks.snapshot IS
    'pg_current_snapshot() of the transaction that took it, as it took it.';
COMMENT ON COLUMN sync.marks.noted IS
    'The last number drawn for a note when it was taken: a note numbered past it was written '
    'after it, whatever cluster the database moved to since — it numbers on, and its '
    'transaction ids start elsewhere. One numbered up to it is judged by the snapshot: one '
    'written in a cluster the database left before the mark may be judged after it, and is '
    'kept for nothing but that.';
COMMENT ON COLUMN sync.marks.xact IS
    'The transaction that took it, when it had written something by then: what it writes '
    'counts as after the mark. NULL: none yet.';

-- How far the prunes went: what a hold judges its mark by. A note pruned
-- after a mark leaves a replica held at it short of it, so a hold refuses a
-- mark the prunes may have gone past.
CREATE TABLE sync.pruned (
    id     INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    noted  BIGINT  NOT NULL DEFAULT 0,
    xact   xid8,
    pruner xid8
);
INSERT INTO sync.pruned DEFAULT VALUES;

COMMENT ON TABLE sync.pruned IS
    'How far the prunes went, one row: a prune locks it, and writes it with the notes it '
    'deletes; a hold locks it shared, and refuses a mark a note pruned may be after. Never by '
    'the clock.';
COMMENT ON COLUMN sync.pruned.noted IS
    'The highest number of a note pruned: a mark that saw fewer drawn may have lost one.';
COMMENT ON COLUMN sync.pruned.xact IS
    'The highest transaction of a note pruned, of this cluster: a mark whose snapshot has a '
    'transaction running at or below it may have lost one. NULL: none.';
COMMENT ON COLUMN sync.pruned.pruner IS
    'The transaction of the last prune that deleted a note: every note pruned was committed '
    'before a mark whose snapshot sees it, so none is after that mark. NULL: none yet.';

ALTER TABLE sync.replicas
    ADD COLUMN lifecycle    TEXT        NOT NULL DEFAULT 'forgotten'
        CHECK (lifecycle IN ('pending', 'active', 'suspended', 'forgotten')),
    ADD COLUMN mark         BIGINT      REFERENCES sync.marks (id),
    ADD COLUMN lifecycle_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    ADD CONSTRAINT replicas_pending_mark CHECK (lifecycle <> 'pending' OR mark IS NOT NULL),
    ADD CONSTRAINT replicas_forgotten_mark CHECK (lifecycle <> 'forgotten' OR mark IS NULL);

-- A replica live is sent to; one not live was forgotten — what the engine
-- kept of it is gone — as is one the engine records before it sees it live
-- (it uploaded, or was answered): the relay makes it active when it does.
UPDATE sync.replicas SET lifecycle = 'active' WHERE live;

-- Who retains notes, read by every prune.
CREATE INDEX replicas_retaining ON sync.replicas (partition_id) WHERE mark IS NOT NULL;

COMMENT ON COLUMN sync.replicas.lifecycle IS
    'pending: held at mark — it has its partition as of the mark — and not live yet: sent '
    'nothing. active: sent to — provisioning while a provisioning is noted for it or its last '
    'snapshot is unconfirmed, running once it confirmed one. suspended: sent nothing since '
    'mark, its uploads filed as ever, what it holds kept. forgotten: what the engine kept of '
    'it is gone, and it is sent nothing until the host makes it live again. Only the engine''s '
    'functions change it, in the host''s transaction; the engine never forgets a replica by '
    'itself.';
COMMENT ON COLUMN sync.replicas.mark IS
    'The mark it is held or suspended at: the notes of its partition (and of none) written '
    'after it are kept, done or not, while it is. NULL: it retains nothing.';
COMMENT ON COLUMN sync.replicas.lifecycle_at IS
    'When it entered its lifecycle state.';

-- The informative alarm a status raises over a replica that retains more:
-- the relay writes it with the rest of what a status judges by.
ALTER TABLE sync.settings
    ADD COLUMN retention_alarm BIGINT   CHECK (retention_alarm > 0),
    ADD COLUMN prune_after     INTERVAL CHECK (prune_after > '0');

COMMENT ON COLUMN sync.settings.retention_alarm IS
    'Bytes of notes a replica held or suspended may retain before a status says so, an alarm '
    'and nothing else. NULL: never.';
COMMENT ON COLUMN sync.settings.prune_after IS
    'How long the relay keeps a note done, as it last started with: a hold refuses a mark '
    'taken longer ago. NULL until a relay runs.';
