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
