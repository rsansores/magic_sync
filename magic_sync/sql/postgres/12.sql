-- The sync engine: the server's side, version 12. Counts kept, and turns.
--
-- How many rows of a table each replica holds, has on its way and has yet to
-- let go of is kept as it changes, rather than counted: a fleet's progress
-- over a large table is read from a few rows a replica. And a server told to
-- sends a few replicas at a time, a bounded number of bytes ahead of what
-- each confirms.

-- A row of a table whose rules do not send it to the replica, held because
-- another row it holds points at it.
ALTER TABLE sync.held ADD COLUMN referenced BOOLEAN NOT NULL DEFAULT false;

COMMENT ON COLUMN sync.held.referenced IS
    'The rules of its table do not send it to the replica: it holds it because another row it '
    'holds points at it, as the last pass that asked about it found. Read only for a table '
    'that has rules: a row of one that has none is always held so, and is not marked.';

-- What a pass asks when rules may send now what was held for another row: of
-- the rows that changed, and of the replicas whose groups did.
CREATE INDEX held_referenced_row ON sync.held (relation, row_key) WHERE referenced;
CREATE INDEX held_referenced ON sync.held (replica_id, relation) WHERE referenced;

-- The rows held of a table a pass has marked, of each audience.
ALTER TABLE sync.audiences ADD COLUMN marked BOOLEAN NOT NULL DEFAULT false;

COMMENT ON COLUMN sync.audiences.marked IS
    'Whether the rows its replicas held before version 12 were noted to be told apart '
    '(sync.held.referenced): once, by the first relay of that version.';

-- Every change of what sync.held and sync.gone record, added up by replica,
-- table and message. Only ever added to by what changes them, so that a pass
-- and a filing never wait for each other here; the relay sums up what each
-- replica confirmed.
CREATE TABLE sync.tally (
    id         BIGSERIAL PRIMARY KEY,
    replica_id UUID      NOT NULL,
    relation   TEXT      NOT NULL,
    sequence   BIGINT    NOT NULL,
    held       BIGINT    NOT NULL,
    referenced BIGINT    NOT NULL,
    gone       BIGINT    NOT NULL
);

CREATE INDEX tally_counts ON sync.tally (replica_id, relation);

COMMENT ON TABLE sync.tally IS
    'How many rows of each table each replica holds and lets go of, by the message that '
    'carries them, as differences: the count is their sum. Written by triggers on sync.held '
    'and sync.gone, never by hand.';
COMMENT ON COLUMN sync.tally.sequence IS
    'The message that carried the rows: they are confirmed once the replica applied it. Of '
    'messages confirmed and summed up, the last.';
COMMENT ON COLUMN sync.tally.held IS
    'Rows held, but those refused and those held only because another row points at them.';
COMMENT ON COLUMN sync.tally.referenced IS
    'Rows held only because another row points at them (sync.held.referenced), but those refused.';
COMMENT ON COLUMN sync.tally.gone IS
    'Rows taken back and not confirmed.';

CREATE FUNCTION sync.tally_held() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO sync.tally (replica_id, relation, sequence, held, referenced, gone)
        SELECT replica_id, relation, sequence,
               count(*) FILTER (WHERE NOT referenced), count(*) FILTER (WHERE referenced), 0
          FROM sync_new WHERE refused IS NULL OR refused < sequence
         GROUP BY 1, 2, 3;
    ELSIF TG_OP = 'DELETE' THEN
        INSERT INTO sync.tally (replica_id, relation, sequence, held, referenced, gone)
        SELECT replica_id, relation, sequence,
               -count(*) FILTER (WHERE NOT referenced), -count(*) FILTER (WHERE referenced), 0
          FROM sync_old WHERE refused IS NULL OR refused < sequence
         GROUP BY 1, 2, 3;
    ELSE
        INSERT INTO sync.tally (replica_id, relation, sequence, held, referenced, gone)
        SELECT replica_id, relation, sequence,
               coalesce(sum(n) FILTER (WHERE NOT referenced), 0),
               coalesce(sum(n) FILTER (WHERE referenced), 0), 0
          FROM (SELECT replica_id, relation, sequence, referenced, 1 AS n FROM sync_new
                 WHERE refused IS NULL OR refused < sequence
                UNION ALL
                SELECT replica_id, relation, sequence, referenced, -1 FROM sync_old
                 WHERE refused IS NULL OR refused < sequence) AS changed
         GROUP BY 1, 2, 3
        HAVING coalesce(sum(n) FILTER (WHERE NOT referenced), 0) <> 0
            OR coalesce(sum(n) FILTER (WHERE referenced), 0) <> 0;
    END IF;
    RETURN NULL;
END;
$$;

CREATE FUNCTION sync.tally_gone() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO sync.tally (replica_id, relation, sequence, held, referenced, gone)
        SELECT replica_id, relation, sequence, 0, 0, count(*) FROM sync_new GROUP BY 1, 2, 3;
    ELSIF TG_OP = 'DELETE' THEN
        INSERT INTO sync.tally (replica_id, relation, sequence, held, referenced, gone)
        SELECT replica_id, relation, sequence, 0, 0, -count(*) FROM sync_old GROUP BY 1, 2, 3;
    ELSE
        INSERT INTO sync.tally (replica_id, relation, sequence, held, referenced, gone)
        SELECT replica_id, relation, sequence, 0, 0, sum(n)
          FROM (SELECT replica_id, relation, sequence, 1 AS n FROM sync_new
                UNION ALL
                SELECT replica_id, relation, sequence, -1 FROM sync_old) AS changed
         GROUP BY 1, 2, 3 HAVING sum(n) <> 0;
    END IF;
    RETURN NULL;
END;
$$;

-- A trigger that reads the rows a statement changed is of one kind of
-- statement each.
CREATE TRIGGER tally_held_insert AFTER INSERT ON sync.held
    REFERENCING NEW TABLE AS sync_new FOR EACH STATEMENT EXECUTE FUNCTION sync.tally_held();
CREATE TRIGGER tally_held_update AFTER UPDATE ON sync.held
    REFERENCING OLD TABLE AS sync_old NEW TABLE AS sync_new
    FOR EACH STATEMENT EXECUTE FUNCTION sync.tally_held();
CREATE TRIGGER tally_held_delete AFTER DELETE ON sync.held
    REFERENCING OLD TABLE AS sync_old FOR EACH STATEMENT EXECUTE FUNCTION sync.tally_held();
CREATE TRIGGER tally_gone_insert AFTER INSERT ON sync.gone
    REFERENCING NEW TABLE AS sync_new FOR EACH STATEMENT EXECUTE FUNCTION sync.tally_gone();
CREATE TRIGGER tally_gone_update AFTER UPDATE ON sync.gone
    REFERENCING OLD TABLE AS sync_old NEW TABLE AS sync_new
    FOR EACH STATEMENT EXECUTE FUNCTION sync.tally_gone();
CREATE TRIGGER tally_gone_delete AFTER DELETE ON sync.gone
    REFERENCING OLD TABLE AS sync_old FOR EACH STATEMENT EXECUTE FUNCTION sync.tally_gone();

-- What is recorded already, counted once.
INSERT INTO sync.tally (replica_id, relation, sequence, held, referenced, gone)
SELECT replica_id, relation, sequence, count(*), 0, 0 FROM sync.held
 WHERE refused IS NULL OR refused < sequence GROUP BY 1, 2, 3;
INSERT INTO sync.tally (replica_id, relation, sequence, held, referenced, gone)
SELECT replica_id, relation, sequence, 0, 0, count(*) FROM sync.gone GROUP BY 1, 2, 3;

-- How large each message waiting is, read without its body.
ALTER TABLE sync.outbox ADD COLUMN size BIGINT;
UPDATE sync.outbox o
   SET size = length(o.head) + length(o.tail)
            + coalesce((SELECT length(b.bytes) FROM sync.bodies b WHERE b.id = o.body), 0);
ALTER TABLE sync.outbox ALTER COLUMN size SET NOT NULL;

COMMENT ON COLUMN sync.outbox.size IS
    'Bytes of the message as the transport is given it: head, body and tail.';

-- Messages the transport took and the replica has not confirmed, kept only
-- by a relay that sends in turns.
CREATE TABLE sync.sent (
    replica_id UUID   NOT NULL,
    sequence   BIGINT NOT NULL,
    size       BIGINT NOT NULL,
    PRIMARY KEY (replica_id, sequence)
);

COMMENT ON TABLE sync.sent IS
    'What the transport took for a replica and it has not confirmed, by message: what a relay '
    'that sends in turns (Settings::turns) counts against the bytes it may be ahead of the '
    'replica by. A row at or below what the replica applied, or from before its last snapshot, '
    'counts no more, and is let go of.';

-- A replica whose outbox is replaced by a snapshot while it waits for its
-- turn, or has it, keeps its place.
ALTER TABLE sync.chains ADD COLUMN waiting_since TIMESTAMPTZ;

COMMENT ON COLUMN sync.chains.waiting_since IS
    'Since when it waits for a turn (sync.turns), when what it waited with was replaced by a '
    'snapshot written later; of one whose turn it was, since that came. NULL once it is sent '
    'something.';

-- The replicas sent a large outbox, a few at a time.
CREATE TABLE sync.turns (
    replica_id UUID        PRIMARY KEY,
    through    BIGINT      NOT NULL,
    taken_at   TIMESTAMPTZ,
    lapsed_at  TIMESTAMPTZ,
    CONSTRAINT turns_taken CHECK ((taken_at IS NULL) <> (lapsed_at IS NULL))
);

COMMENT ON TABLE sync.turns IS
    'The replicas whose turn came and who have not confirmed all it covers: sent to while '
    'taken_at is set, waiting for another turn, behind those that waited since before '
    'lapsed_at, while it is not.';
COMMENT ON COLUMN sync.turns.through IS
    'The last message written for the replica when its turn came: the turn is over once it '
    'confirms it, and what was written since waits for the next.';
COMMENT ON COLUMN sync.turns.taken_at IS
    'When the turn it has came. NULL: it has none now.';
COMMENT ON COLUMN sync.turns.lapsed_at IS
    'When it lost its turn: it left what it was sent unconfirmed for too long, or could not '
    'be reached. '
    'NULL: it has one.';
