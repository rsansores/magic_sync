-- The sync engine: the server's side, version 13. What a former holder sent.
--
-- A device that was a replica and is not any more may still have records to
-- hand in, under the replica's id. What of them the server cannot file waits
-- in the inbox beside what the replica's present holder sent: a row both have
-- is kept once from each, as neither says which is the newer, and what files
-- a former holder's again files only records.
ALTER TABLE sync.inbox ADD COLUMN former BOOLEAN NOT NULL DEFAULT false;

DROP INDEX sync.inbox_row;
CREATE UNIQUE INDEX inbox_row
    ON sync.inbox (replica_id, sync.digest(relation), sync.digest(row_key), former);

COMMENT ON COLUMN sync.inbox.former IS
    'A device that held the replica''s id before its present holder sent it: only a record is '
    'filed of it.';
