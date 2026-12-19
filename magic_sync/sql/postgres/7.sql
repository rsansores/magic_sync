-- The sync engine: the server's side, version 7. Digests compared apart from
-- the filing that brings them.
--
-- Comparing what a replica says it holds with what the server records reads
-- every row the server records it holding: for a large replica, longer than
-- an upload may take to file. The filing keeps the digests, and the relay
-- compares them in transactions of their own, bounded in time; a comparison
-- that fails is recorded beside the replica and holds back nothing.

CREATE TABLE sync.digests (
    replica_id   UUID        PRIMARY KEY REFERENCES sync.replicas (replica_id) ON DELETE CASCADE,
    applied      BIGINT      NOT NULL,
    digests      JSONB       NOT NULL,
    received_at  TIMESTAMPTZ NOT NULL,
    held_changes BIGINT      NOT NULL
);

CREATE INDEX digests_waiting ON sync.digests (received_at);

COMMENT ON TABLE sync.digests IS
    'Digests a replica sent, waiting to be compared with what the server records it holding: '
    'the latest of each replica, kept while they are due. Gone once compared, or once the '
    'replica or the server moved on from what they were read against.';
COMMENT ON COLUMN sync.digests.applied IS
    'The last message the replica said it applied when it read them, the last the server had '
    'sent it: compared only while that is still the last.';
COMMENT ON COLUMN sync.digests.digests IS
    'What it said it holds, per table: [{table, count, fingerprint}].';
COMMENT ON COLUMN sync.digests.received_at IS
    'When the first digests of the replica still waiting were filed — later ones replace them '
    'in their place: the digests that waited longest are compared first.';
COMMENT ON COLUMN sync.digests.held_changes IS
    'sync.replicas.held_changes when they were kept: compared only while no upload changed what '
    'they are compared with since.';

ALTER TABLE sync.replicas
    ADD COLUMN compare_failed_at TIMESTAMPTZ,
    ADD COLUMN compare_failure   TEXT,
    ADD COLUMN held_changes      BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN digests_dropped    BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN digests_dropped_at TIMESTAMPTZ;

COMMENT ON COLUMN sync.replicas.compare_failed_at IS
    'When comparing its digests last failed — it took longer than the server lets it, or the '
    'database failed: not tried again before the next digests come. NULL once a comparison '
    'reads what it holds to the end; digests not due, or dropped out of date, leave it be.';
COMMENT ON COLUMN sync.replicas.compare_failure IS
    'Why, while compare_failed_at says it failed.';
COMMENT ON COLUMN sync.replicas.held_changes IS
    'How many times what the server compares its digests with changed by what it uploaded — a '
    'row it held let go of, a row it refused, a row of a setting of its own or an answer to a '
    'wish written or deleted — rather than by a message sent it: digests read before are '
    'compared no more. An upload that changes none of it, however often it comes, leaves them '
    'be. Kept by the filing itself, at each place that changes any of it; no trigger.';
COMMENT ON COLUMN sync.replicas.digests_dropped IS
    'Digests of it kept to be compared and dropped out of date — the server sent it more, or an '
    'upload of it changed what they are compared with (held_changes), before they were claimed, '
    'while they were read, or before a difference they showed was acted on. Digests replaced by '
    'later ones, or not kept at all, are not counted. A replica whose count keeps rising is '
    'never compared.';
COMMENT ON COLUMN sync.replicas.digests_dropped_at IS
    'When digests of it were last dropped out of date.';
