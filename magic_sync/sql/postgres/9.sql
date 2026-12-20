-- The sync engine: the server's side, version 9. What each audience declares,
-- kept part by part, so that a deploy that changes its schema sends only what
-- would arrive different.
--
-- The relay compared a digest of what an audience declares with the one it
-- last ran with, and could tell only that something changed. It keeps the
-- declaration part by part beside the digest, table by table: a database of
-- an earlier step has only the digest, and the first relay that finds it
-- equal to its own keeps the parts too, sending nothing.

ALTER TABLE sync.audiences ADD COLUMN tables JSONB;

COMMENT ON COLUMN sync.audiences.tables IS
    'What the audience declared when the relay last ran, part by part: {replicas, tables: '
    '{<table>: {place, relation, key, rule, columns, reads, codec, version}}} — what the '
    'digest in declared is of, as the engine compares a deploy''s with it. NULL until a relay '
    'of schema 9 or later ran with the declaration whose digest declared holds.';

-- A deploy that changes how a table's rows are written, or which replica
-- holds which, sends only what would arrive different: no audience is
-- provisioned again for it.
--
-- refresh: every row of relation the audience's replicas hold, a batch at a
-- time, encoded again and sent where its fingerprint differs from what the
-- replica was sent; rebase: the same, but nothing sent — the fingerprints
-- taken again, as when only columns were dropped; reruled: what the
-- audience's rules send the replicas of partition_id (every partition, when
-- NULL) of relation compared with what they hold, the difference sent and
-- taken back. A refresh or a rebase keeps in row_key the last key it went
-- past, so that it goes on where it was.
ALTER TABLE sync.notes ADD COLUMN audience TEXT;
ALTER TABLE sync.notes DROP CONSTRAINT notes_kind_check;
ALTER TABLE sync.notes ADD CONSTRAINT notes_kind_check
    CHECK (kind IN ('row', 'retry', 'members', 'assigned', 'resync', 'rerouted', 'refresh',
                    'rebase', 'reruled'));

COMMENT ON COLUMN sync.notes.kind IS
    'row: a row of relation changed. retry: a row set aside is tried again where it was set '
    'aside, and nothing else. members: a row joined or left a group. assigned: a group was '
    'given to or taken from replica_id. rerouted: what a routed table''s view reads of '
    'relation changed in partition_id — in every partition, when NULL. resync: replica_id is '
    'provisioned again. refresh: every row of relation the replicas of audience hold — of '
    'partition_id, or replica_id, when given — is encoded again, a batch at a time, and sent '
    'where it differs from what was sent; row_key is the last key gone past. rebase: the '
    'same, its fingerprints taken again and nothing sent. reruled: what the rules of audience '
    'send the replicas of partition_id of relation (every partition, when NULL) is compared '
    'with what they hold.';
COMMENT ON COLUMN sync.notes.audience IS
    'The audience a refresh, a rebase or a reruled note is of: a table two audiences hold is '
    'written and placed by each its own way. NULL for every other kind.';

-- An audience's refreshes, rebases and rules to compare again, oldest first.
CREATE INDEX notes_refresh ON sync.notes (audience, id)
    WHERE kind IN ('refresh', 'rebase', 'reruled') AND done_at IS NULL;

-- What each replica says of how it maps each table it holds (the version
-- of the mapping, a label of the host's): the server sends a table's rows
-- again as written now only to a replica of the version it declares, and
-- marks what would arrive different to one of another (sync.held.lagged),
-- to send it again once the replica says it is of the version declared.
CREATE TABLE sync.accepted (
    replica_id    UUID        NOT NULL,
    relation      TEXT        NOT NULL,
    version       TEXT        NOT NULL,
    said_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    pending       BOOLEAN     NOT NULL DEFAULT false,
    first_version TEXT,
    first_declared TEXT,
    misread       BOOLEAN     NOT NULL DEFAULT false,
    PRIMARY KEY (replica_id, relation)
);

COMMENT ON COLUMN sync.accepted.pending IS
    'The version changed since the relay last looked: the relay — of whatever build filed it — '
    'refreshes the table for the replica if it is the version it declares.';

COMMENT ON COLUMN sync.accepted.first_version IS
    'The first version the replica said of the table, until the relay looks: what it was sent '
    'before it said any (sync.held.lagged NULL) it read at it.';

COMMENT ON COLUMN sync.accepted.first_declared IS
    'The version its audience declared as the relay last ran (sync.audiences.tables) when the '
    'replica first said one, until the relay looks: what it was sent before, it was sent at it. '
    'Read at another version than that one and than the one the relay declares, it is lagged '
    '(misread).';

COMMENT ON COLUMN sync.accepted.misread IS
    'What the replica was sent before it said any version of the table (sync.held.lagged NULL) '
    'it read at neither the version it was sent at nor the one the relay declared as it looked: '
    'lagged, as if marked.';

COMMENT ON TABLE sync.accepted IS
    'The version of each table''s mapping each replica said it maps rows by, last it said: '
    'none said is the empty version. A replica of another version than the one declared is '
    'not refreshed: what would arrive different is marked lagged.';

ALTER TABLE sync.held ADD COLUMN lagged BOOLEAN;

COMMENT ON COLUMN sync.held.lagged IS
    'True: sent while the replica mapped the table at another version than the one declared, '
    'or sent otherwise than written now while it did — it may hold it otherwise, whatever its '
    'fingerprint; sent again once the replica says it is of the version declared. NULL: sent '
    'before the replica said any version of the table: lagged when what the replica first said '
    'shows it read it otherwise (sync.accepted.misread).';

-- A replica's rows to send again once it is of the version declared.
CREATE INDEX held_lagged ON sync.held (replica_id, relation) WHERE lagged;

-- The host's version of its schema the relay last ran with: a relay of an
-- earlier one does not take the engine's lock, unless the host allows going
-- back.
ALTER TABLE sync.version ADD COLUMN schema_version BIGINT;

COMMENT ON COLUMN sync.version.schema_version IS
    'The host''s schema version (Settings::schema_version) of the relay that last took the '
    'engine''s lock: one of a lower version stands by, unless its host allows going back '
    '(Settings::allow_rollback). NULL until a relay that says one runs.';
