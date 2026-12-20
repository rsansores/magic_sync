-- The sync engine: the server's side, version 11. Provisioning by adoption.
--
-- A replica that holds its partition as of a mark — held at it before it
-- was live, or suspended at it — is provisioned from it: a row that did not
-- change since goes as its key and what the replica knows it by, one that
-- did goes whole. What changed since is told by the notes kept for it, and
-- by the passes: never by the clock.

-- The pass that planned each note: a number it drew from the notes'
-- sequence, so a note planned after a mark was planned by a pass that drew
-- past what the mark saw drawn (sync.marks.noted) — whatever cluster the
-- database moved to since, and whatever the clocks say. A pass and a
-- suspension take turns: a pass that drew before a suspension's mark
-- committed before it. NULL: planned before this step, which is before any
-- mark of this version.
ALTER TABLE sync.notes ADD COLUMN done_by BIGINT;

COMMENT ON COLUMN sync.notes.done_by IS
    'The number the pass that planned it drew from the notes'' sequence: planned after a mark '
    'when past the mark''s noted. NULL: pending, or planned before version 11.';

-- How a replica sent to is to be provisioned: by adoption from its mark,
-- once, by the next pass that provisions it. mark: it has its partition as
-- of its mark, held there before it was live; held: it holds what the engine
-- records it holding, as of its mark — it was suspended there.
ALTER TABLE sync.replicas
    ADD COLUMN adopting TEXT CHECK (adopting IN ('mark', 'held')),
    ADD COLUMN protocol INTEGER,
    ADD CONSTRAINT replicas_adopting_mark
        CHECK (adopting IS NULL OR (lifecycle = 'active' AND mark IS NOT NULL));

-- Every replica the engine knows before this step ran a build of protocol
-- 1, the last before kept rows: it is taken to speak it until it says it
-- applied a message past the last it said, from a build of another — one
-- offline when resumed is provisioned from scratch, not sent a message it
-- would wait on.
UPDATE sync.replicas SET protocol = 1;

COMMENT ON COLUMN sync.replicas.adopting IS
    'It is provisioned by adoption from mark by the next pass that provisions it, then NULL. '
    'mark: it has its partition as of the mark. held: it holds what sync.held records, as of '
    'the mark. NULL: from scratch.';
COMMENT ON COLUMN sync.replicas.protocol IS
    'The protocol the replica''s last upload spoke: one that cannot read a provisioning by '
    'adoption is provisioned from scratch. NULL: it never uploaded, and is new since version 11.';

-- How a bulk load ended, as a mark judges it, never by the clock: the
-- transaction that finished it — every write of the load committed before
-- it — and the number the pass that settled it drew from the notes'
-- sequence, as a pass draws one for the notes it plans. A replica provisioned
-- by adoption from a mark the load is not both finished and settled by, and
-- that it is not held by, may lack what the load wrote unnoted: those rows
-- go whole to it.
ALTER TABLE sync.bulk_loads
    ADD COLUMN finished_xact xid8,
    ADD COLUMN settled_by BIGINT;

COMMENT ON COLUMN sync.bulk_loads.finished_xact IS
    'The transaction that finished it: a mark that sees it committed sees every write of it. '
    'NULL: open, or finished before version 11.';
COMMENT ON COLUMN sync.bulk_loads.settled_by IS
    'The number the pass that settled it drew from the notes'' sequence: settled before a '
    'suspension when no more than its mark''s noted. NULL: not settled, or before version 11.';
