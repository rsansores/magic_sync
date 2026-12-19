-- The sync engine: the server's side, version 7. Digests compared apart from
-- the filing that brings them.
--
-- Comparing what a replica says it holds with what the server records reads
-- every row the server records it holding: for a large replica, longer than
-- an upload may take to file. The filing keeps the digests, and the relay
-- compares them in transactions of their own, bounded in time; a comparison
-- that fails is recorded beside the replica and holds back nothing.

CREATE TABLE sync.digests (
    replica_id  UUID        PRIMARY KEY REFERENCES sync.replicas (replica_id) ON DELETE CASCADE,
    applied     BIGINT      NOT NULL,
    digests     JSONB       NOT NULL,
    received_at TIMESTAMPTZ NOT NULL
);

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
    'When the upload that carried them was filed: compared only while it is the last upload '
    'from the replica the server filed (sync.replicas.last_heard_at).';

ALTER TABLE sync.replicas
    ADD COLUMN compare_failed_at TIMESTAMPTZ,
    ADD COLUMN compare_failure   TEXT;

COMMENT ON COLUMN sync.replicas.compare_failed_at IS
    'When comparing its digests last failed — it took longer than the server lets it, or the '
    'database failed: not tried again before the next digests come. NULL once one is compared.';
COMMENT ON COLUMN sync.replicas.compare_failure IS
    'Why, while compare_failed_at says it failed.';
