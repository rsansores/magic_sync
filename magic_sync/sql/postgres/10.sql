-- The sync engine: the server's side, version 10. Bulk loads by partition.
--
-- A bulk load writes a partition wholesale — a seed, an import — without a
-- note per row: a transaction enlisted in a load (`bulk::Load::enlist`)
-- notes no insert, nor update that keeps the row's key and what it points
-- at, of a row of a table with the partition column
-- (`sync.note_partitioned_row`) that is in the load's partition before and
-- after the write, and no insert of a group table's row there
-- (`sync.note_partitioned_group`); it records which tables it wrote so
-- (`sync.bulk_tables`). Who already has what the load wrote says so
-- (`held_by`); every other replica of the partition sent to is provisioned
-- again once the relay sees the load finished, and one of another partition
-- that a table the load wrote may reach is sent only the difference: what
-- the rules give it compared with what it holds (`reruled`, for its replica
-- alone), and the rows of the load's partition it holds encoded again and
-- sent where they differ from what it was sent (`refresh`, for its replica
-- alone and the rows of the partition in `rows_of`).

CREATE TABLE sync.bulk_loads (
    id           BIGSERIAL   PRIMARY KEY,
    partition_id UUID        NOT NULL,
    mark         BIGINT      NOT NULL REFERENCES sync.marks (id),
    why          TEXT        NOT NULL,
    began_at     TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    finished_at  TIMESTAMPTZ,
    settled_at   TIMESTAMPTZ,
    CONSTRAINT bulk_loads_settled CHECK (settled_at IS NULL OR finished_at IS NOT NULL)
);

-- The relay's read, on every pass: the loads finished and not settled yet.
CREATE INDEX bulk_loads_unsettled ON sync.bulk_loads (id) WHERE settled_at IS NULL;

COMMENT ON TABLE sync.bulk_loads IS
    'Loads of one partition whose rows are not noted: a transaction enlisted in an open one '
    '(sync.bulk) notes no row that is in the partition before and after its write. No time '
    'limit: a load is open until it is finished.';
COMMENT ON COLUMN sync.bulk_loads.mark IS
    'The mark taken when it began: whoever holds the load has the partition as of the mark, '
    'and what the load wrote after it.';
COMMENT ON COLUMN sync.bulk_loads.why IS
    'What the host said the load is, for an operator.';
COMMENT ON COLUMN sync.bulk_loads.finished_at IS
    'When it was finished: no transaction is enlisted in it since, and none enlisted in it was '
    'still running. NULL: open, and the notes of its partition written after its mark are '
    'kept.';
COMMENT ON COLUMN sync.bulk_loads.settled_at IS
    'When the relay, in a pass that saw it finished, provisioned again the replicas of its '
    'partition sent to, and noted for those of another a table it wrote may reach what to '
    'compare (reruled) and encode again (refresh, rows_of). NULL: not yet.';

CREATE TABLE sync.bulk_holders (
    load_id    BIGINT NOT NULL REFERENCES sync.bulk_loads (id) ON DELETE CASCADE,
    replica_id UUID   NOT NULL,
    PRIMARY KEY (load_id, replica_id)
);

COMMENT ON TABLE sync.bulk_holders IS
    'The replicas a host said have what a load writes, besides what the engine sends them: '
    'held at its mark when they were not live yet.';

-- No key: each transaction of a load records its own rows, so that pages
-- side by side never wait for one another's uncommitted ones.
CREATE TABLE sync.bulk_tables (
    load_id  BIGINT NOT NULL REFERENCES sync.bulk_loads (id) ON DELETE CASCADE,
    relation TEXT   NOT NULL
);

CREATE INDEX bulk_tables_load ON sync.bulk_tables (load_id);

COMMENT ON TABLE sync.bulk_tables IS
    'The tables a load wrote rows of without noting them — as the engine knows a table, or a '
    'group table by the name its grouped rows declare — recorded by the triggers once a '
    'transaction, load and table, a table as many times as transactions wrote it: what a '
    'replica of another partition is compared for once the load is settled.';

-- A refresh of the rows of one partition only, and a rule compared again
-- for one replica.
ALTER TABLE sync.notes ADD COLUMN rows_of UUID;

COMMENT ON COLUMN sync.notes.kind IS
    'row: a row of relation changed. retry: a row set aside is tried again where it was set '
    'aside, and nothing else. members: a row joined or left a group. assigned: a group was '
    'given to or taken from replica_id. rerouted: what a routed table''s view reads of '
    'relation changed in partition_id — in every partition, when NULL. resync: replica_id is '
    'provisioned again. refresh: every row of relation the replicas of audience hold — of '
    'partition_id, or replica_id, when given; of the partition rows_of, when given — is '
    'encoded again, a batch at a time, and sent where it differs from what was sent; row_key '
    'is the last key gone past. rebase: the same, its fingerprints taken again and nothing '
    'sent. reruled: what the rules of audience send the replicas of partition_id of relation '
    '(every partition, when NULL), or replica_id alone, when given, is compared with what '
    'they hold.';

COMMENT ON COLUMN sync.notes.rows_of IS
    'For a refresh noted when a bulk load was settled: only the rows of relation in this '
    'partition, of the replica in replica_id, are encoded again — a row whose fingerprint was '
    'never taken is sent. NULL: every row.';

-- The partition of the open load this transaction is enlisted in, or NULL.
-- Enlisted: a READ COMMITTED transaction whose sync.bulk names the load and
-- the transaction itself, as enlisting set it, while the load is open —
-- read after taking the load's advisory lock shared, which a finish takes
-- alone: a finish waits for every transaction that wrote unnoted, and one
-- that comes after it is not enlisted. Any other value — a load unknown or
-- finished, a setting left by another transaction or written by hand, a
-- transaction of another isolation — enlists in nothing: every write is
-- noted, and a warning says so, once a transaction.
CREATE FUNCTION sync.bulk_partition() RETURNS UUID LANGUAGE plpgsql AS $$
DECLARE
    v_bulk      TEXT := current_setting('sync.bulk', true);
    v_load      BIGINT;
    v_partition UUID;
BEGIN
    IF v_bulk IS NULL OR v_bulk = '' THEN
        RETURN NULL;
    END IF;
    IF v_bulk ~ '^[0-9]{1,18}/[0-9]{1,20}$'
       AND split_part(v_bulk, '/', 2) = pg_current_xact_id()::TEXT
       AND current_setting('transaction_isolation') = 'read committed' THEN
        v_load := split_part(v_bulk, '/', 1)::BIGINT;
        PERFORM pg_advisory_xact_lock_shared(1396853835, (v_load % 2147483647)::INTEGER);
        SELECT partition_id INTO v_partition FROM sync.bulk_loads
         WHERE id = v_load AND finished_at IS NULL;
        IF FOUND THEN
            RETURN v_partition;
        END IF;
    END IF;
    IF current_setting('sync.bulk_refused', true) IS DISTINCT FROM v_bulk THEN
        RAISE WARNING 'sync.bulk is %, which enlists this transaction in no open bulk load: its writes are noted', v_bulk
            USING HINT = 'Enlist a READ COMMITTED transaction with bulk::Load::enlist, in it, while the load is open.';
        PERFORM set_config('sync.bulk_refused', v_bulk, true);
    END IF;
    RETURN NULL;
END;
$$;

-- Records that the load the transaction is enlisted in wrote rows of
-- p_relation unnoted: once a transaction, load and table.
CREATE FUNCTION sync.bulk_touched(p_relation TEXT) RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    v_seen TEXT := coalesce(current_setting('sync.bulk_touched', true), '');
    v_this TEXT := '|' || split_part(current_setting('sync.bulk'), '/', 1) || ':' || p_relation
                   || '|';
BEGIN
    IF strpos(v_seen, v_this) = 0 THEN
        INSERT INTO sync.bulk_tables (load_id, relation)
        VALUES (split_part(current_setting('sync.bulk'), '/', 1)::BIGINT, p_relation);
        PERFORM set_config('sync.bulk_touched', v_seen || v_this, true);
    END IF;
END;
$$;

-- `sync.note_row`, for a table with the partition column (as
-- `Engine::triggers` prints it): an insert of a row in the partition of the
-- load the transaction is enlisted in, or an update of one there before and
-- after that keeps its key and what it points at, is not noted, and the
-- table is recorded as written by the load. A delete, a row that crosses
-- into or out of the partition, a key changed and a row that points
-- elsewhere are noted as ever: what it pointed at, and where its old key
-- was held, are the plan's to look at. Same arguments.
CREATE FUNCTION sync.note_partitioned_row() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    v_keys    INTEGER := TG_ARGV[2]::INTEGER;
    v_key     TEXT[]  := TG_ARGV[3:2 + v_keys];
    v_refs    INTEGER := TG_ARGV[3 + v_keys]::INTEGER;
    v_at      INTEGER := 4 + v_keys;
    v_owned   TEXT[];
    v_columns INTEGER;
    v_new     JSONB;
    v_old     JSONB;
    v_new_key TEXT;
    v_old_key TEXT;
    v_note    BIGINT;
    v_newest  BIGINT;
    v_parent  TEXT;
    v_parts   INTEGER;
    v_bulk    UUID;
    v_quiet   BOOLEAN;
BEGIN
    -- Written by a bulk load, in its partition before and after.
    IF TG_OP <> 'DELETE' AND TG_ARGV[1] <> '' THEN
        v_bulk := sync.bulk_partition();
        IF v_bulk IS NOT NULL AND (to_jsonb(NEW) ->> TG_ARGV[1])::UUID = v_bulk THEN
            v_quiet := TG_OP = 'INSERT';
            IF NOT v_quiet THEN
                v_old := to_jsonb(OLD);
                v_new := to_jsonb(NEW);
                -- Its key the same, and everything it points at.
                v_quiet := (v_old ->> TG_ARGV[1])::UUID = v_bulk
                       AND (SELECT bool_and(v_old ->> k IS NOT DISTINCT FROM v_new ->> k)
                              FROM unnest(v_key) AS a(k));
                FOR i IN 1..v_refs LOOP
                    v_columns := TG_ARGV[v_at + 1]::INTEGER;
                    v_quiet := v_quiet
                           AND (SELECT bool_and(v_old ->> c IS NOT DISTINCT FROM v_new ->> c)
                                  FROM unnest(TG_ARGV[v_at + 2:v_at + 1 + v_columns]) AS a(c));
                    v_at := v_at + 2 + v_columns;
                END LOOP;
                v_at := 4 + v_keys;
                v_old := NULL;
                v_new := NULL;
            END IF;
            IF v_quiet THEN
                PERFORM sync.bulk_touched(TG_ARGV[0]);
                RETURN NULL;
            END IF;
        END IF;
    END IF;
    FOR i IN 1..v_refs LOOP
        v_at := v_at + 2 + TG_ARGV[v_at + 1]::INTEGER;
    END LOOP;
    v_owned := coalesce(TG_ARGV[v_at:], '{}');
    IF TG_OP <> 'DELETE' THEN
        v_new := to_jsonb(NEW);
        SELECT string_agg(v_new ->> k, '|' ORDER BY n) INTO v_new_key
          FROM unnest(v_key) WITH ORDINALITY AS a(k, n);
    END IF;
    IF TG_OP <> 'INSERT' THEN
        v_old := to_jsonb(OLD);
        IF TG_OP = 'UPDATE' AND (v_old - v_owned)::text = (v_new - v_owned)::text THEN
            RETURN NULL;
        END IF;
        SELECT string_agg(v_old ->> k, '|' ORDER BY n) INTO v_old_key
          FROM unnest(v_key) WITH ORDINALITY AS a(k, n);
    END IF;
    IF v_old_key IS NOT NULL AND (v_old_key IS DISTINCT FROM v_new_key OR (TG_ARGV[1] <> ''
       AND v_old ->> TG_ARGV[1] IS DISTINCT FROM v_new ->> TG_ARGV[1])) THEN
        INSERT INTO sync.notes (kind, relation, row_key, partition_id)
        VALUES ('row', TG_ARGV[0], v_old_key,
                CASE WHEN TG_ARGV[1] = '' THEN NULL ELSE (v_old ->> TG_ARGV[1])::UUID END)
        RETURNING id INTO v_note;
    END IF;
    IF v_new_key IS NOT NULL THEN
        INSERT INTO sync.notes (kind, relation, row_key, partition_id)
        VALUES ('row', TG_ARGV[0], v_new_key,
                CASE WHEN TG_ARGV[1] = '' THEN NULL ELSE (v_new ->> TG_ARGV[1])::UUID END)
        RETURNING id INTO v_newest;
        v_note := coalesce(v_note, v_newest);
    END IF;
    v_at := 4 + v_keys;
    FOR i IN 1..CASE WHEN v_old IS NULL THEN 0 ELSE v_refs END LOOP
        v_columns := TG_ARGV[v_at + 1]::INTEGER;
        SELECT string_agg(v_old ->> c, '|' ORDER BY n), count(v_old ->> c) INTO v_parent, v_parts
          FROM unnest(TG_ARGV[v_at + 2:v_at + 1 + v_columns]) WITH ORDINALITY AS a(c, n);
        IF v_parts = v_columns THEN
            INSERT INTO sync.pointed (note, relation, row_key) VALUES (v_note, TG_ARGV[v_at], v_parent)
            ON CONFLICT DO NOTHING;
        END IF;
        v_at := v_at + 2 + v_columns;
    END LOOP;
    RETURN NULL;
END;
$$;

-- `sync.note_group`, for a group table with the partition column (as
-- `Engine::triggers` prints it): an insert of a row in the partition of the
-- load the transaction is enlisted in is not noted, and the group table is
-- recorded as written by the load. An update and a delete are noted as
-- ever. Same arguments.
CREATE FUNCTION sync.note_partitioned_group() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    v_bulk UUID;
BEGIN
    IF TG_OP = 'INSERT' AND TG_ARGV[3] <> '' THEN
        v_bulk := sync.bulk_partition();
        IF v_bulk IS NOT NULL AND (to_jsonb(NEW) ->> TG_ARGV[3])::UUID = v_bulk THEN
            PERFORM sync.bulk_touched(TG_ARGV[0]);
            RETURN NULL;
        END IF;
    END IF;
    INSERT INTO sync.notes (kind, relation, row_key, replica_id, partition_id, previous)
    SELECT TG_ARGV[2], TG_ARGV[0], r ->> TG_ARGV[1],
           CASE WHEN TG_ARGV[2] = 'assigned' THEN (r ->> TG_ARGV[1])::UUID END,
           CASE WHEN TG_ARGV[3] = '' THEN NULL ELSE (r ->> TG_ARGV[3])::UUID END,
           CASE WHEN TG_ARGV[2] = 'members' THEN r END
      FROM (SELECT DISTINCT r
              FROM unnest(ARRAY[
                       CASE WHEN TG_OP = 'DELETE' THEN NULL ELSE to_jsonb(NEW) END,
                       CASE WHEN TG_OP = 'INSERT' THEN NULL ELSE to_jsonb(OLD) END]) AS r
             WHERE r IS NOT NULL) AS versions;
    RETURN NULL;
END;
$$;
