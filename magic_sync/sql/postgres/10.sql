-- The sync engine: the server's side, version 10. Bulk loads by partition.
--
-- A bulk load writes a partition wholesale — a seed, an import — without a
-- note per row: a transaction enlisted in a load (`bulk::Load::enlist`)
-- notes nothing of a row that is in the load's partition before and after
-- the write. Who already has what the load wrote says so (`held_by`); every
-- other replica of the partition sent to is provisioned again once the
-- relay sees the load finished.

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
    'still running. NULL: open.';
COMMENT ON COLUMN sync.bulk_loads.settled_at IS
    'When the relay provisioned again the replicas of its partition sent to that do not hold '
    'it, in a pass that saw it finished. NULL: not yet.';

CREATE TABLE sync.bulk_holders (
    load_id    BIGINT NOT NULL REFERENCES sync.bulk_loads (id) ON DELETE CASCADE,
    replica_id UUID   NOT NULL,
    PRIMARY KEY (load_id, replica_id)
);

COMMENT ON TABLE sync.bulk_holders IS
    'The replicas a host said have what a load writes, besides what the engine sends them: '
    'held at its mark when they were not live yet.';

-- The partition of the open load this transaction is enlisted in, or NULL.
-- Enlisted: sync.bulk names the load and this transaction, as enlisting set
-- it, and the load is open. Any other value — a load unknown or finished, a
-- setting left by another transaction or written by hand — enlists in
-- nothing: every write is noted, and a warning says so, once a transaction.
CREATE FUNCTION sync.bulk_partition() RETURNS UUID LANGUAGE plpgsql AS $$
DECLARE
    v_bulk      TEXT := current_setting('sync.bulk', true);
    v_partition UUID;
BEGIN
    IF v_bulk IS NULL OR v_bulk = '' THEN
        RETURN NULL;
    END IF;
    IF v_bulk ~ '^[0-9]{1,18}/[0-9]{1,20}$'
       AND split_part(v_bulk, '/', 2) = pg_current_xact_id()::TEXT THEN
        SELECT partition_id INTO v_partition FROM sync.bulk_loads
         WHERE id = split_part(v_bulk, '/', 1)::BIGINT AND finished_at IS NULL;
        IF FOUND THEN
            RETURN v_partition;
        END IF;
    END IF;
    IF current_setting('sync.bulk_refused', true) IS DISTINCT FROM v_bulk THEN
        RAISE WARNING 'sync.bulk is %, which enlists this transaction in no open bulk load: its writes are noted', v_bulk
            USING HINT = 'Enlist a transaction with bulk::Load::enlist, in it, while the load is open.';
        PERFORM set_config('sync.bulk_refused', v_bulk, true);
    END IF;
    RETURN NULL;
END;
$$;

-- As in version 1, but a row in the partition of the load the transaction
-- is enlisted in, before and after the write, is not noted, nor what it
-- pointed at. A row of a table without the partition column, or that
-- crosses into or out of the partition, is noted as ever.
CREATE OR REPLACE FUNCTION sync.note_row() RETURNS TRIGGER LANGUAGE plpgsql AS $$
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
BEGIN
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
        -- As text: a number written at another scale (1.0, 1.00) is equal
        -- as jsonb, and reads otherwise on a replica.
        IF TG_OP = 'UPDATE' AND (v_old - v_owned)::text = (v_new - v_owned)::text THEN
            RETURN NULL;
        END IF;
        SELECT string_agg(v_old ->> k, '|' ORDER BY n) INTO v_old_key
          FROM unnest(v_key) WITH ORDINALITY AS a(k, n);
    END IF;
    -- Written by a bulk load, in its partition before and after.
    v_bulk := sync.bulk_partition();
    IF v_bulk IS NOT NULL AND TG_ARGV[1] <> ''
       AND (v_old IS NULL OR (v_old ->> TG_ARGV[1])::UUID = v_bulk)
       AND (v_new IS NULL OR (v_new ->> TG_ARGV[1])::UUID = v_bulk) THEN
        RETURN NULL;
    END IF;
    -- A row deleted, whose key changed, or that moved to another partition
    -- is gone from where it was: noted there first — a plan that reads only
    -- this note takes the row back before it sends it anywhere — and that
    -- first note keeps what it pointed at.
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
    -- What the version before pointed at, with the note of its key.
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

-- As in version 1, but a group row in the partition of the load the
-- transaction is enlisted in, before and after the write, is not noted.
CREATE OR REPLACE FUNCTION sync.note_group() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    v_bulk UUID := sync.bulk_partition();
BEGIN
    IF v_bulk IS NOT NULL AND TG_ARGV[3] <> ''
       AND (TG_OP = 'INSERT' OR (to_jsonb(OLD) ->> TG_ARGV[3])::UUID = v_bulk)
       AND (TG_OP = 'DELETE' OR (to_jsonb(NEW) ->> TG_ARGV[3])::UUID = v_bulk) THEN
        RETURN NULL;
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

-- As in version 4, but the partition of the load the transaction is
-- enlisted in is not noted: every other partition the statement touched is,
-- and so a row moved into or out of the load's partition is noted on the
-- other side.
CREATE OR REPLACE FUNCTION sync.note_reroute() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    v_read TEXT;
    v_rows TEXT;
    v_bulk UUID;
BEGIN
    IF TG_OP = 'TRUNCATE' THEN
        INSERT INTO sync.notes (kind, relation) VALUES ('rerouted', TG_ARGV[0]);
        RETURN NULL;
    END IF;
    IF TG_ARGV[1] <> '' THEN
        v_bulk := sync.bulk_partition();
    END IF;
    SELECT CASE WHEN TG_ARGV[1] = '' THEN 'NULL::uuid' ELSE format('%I', TG_ARGV[1]) END
           || ' AS sync_partition'
           || coalesce(string_agg(format(', %I::text', c), '' ORDER BY n), '')
      INTO v_read
      FROM unnest(TG_ARGV[2:]) WITH ORDINALITY AS a(c, n);
    v_rows := CASE TG_OP
        WHEN 'INSERT' THEN format('SELECT %s FROM sync_new', v_read)
        WHEN 'DELETE' THEN format('SELECT %s FROM sync_old', v_read)
        ELSE format('(SELECT %1$s FROM sync_old EXCEPT ALL SELECT %1$s FROM sync_new) '
                    'UNION ALL (SELECT %1$s FROM sync_new EXCEPT ALL SELECT %1$s FROM sync_old)',
                    v_read)
    END;
    EXECUTE format('INSERT INTO sync.notes (kind, relation, partition_id) '
                   'SELECT DISTINCT ''rerouted'', $1, r.sync_partition FROM (%s) AS r '
                   'WHERE $2::uuid IS NULL OR r.sync_partition IS DISTINCT FROM $2', v_rows)
        USING TG_ARGV[0], v_bulk;
    RETURN NULL;
END;
$$;
