-- The sync engine: a replica's side, version 6. A replica forgets rows of
-- its own history it no longer needs to keep, as the host declares
-- (`replica::Evictions`), and nothing else does: a row of history the server
-- has not filed is not deleted, and one deleted leaves no note behind.
--
-- `sync_evicting`: a row while the engine forgets rows, inside its own
-- transaction: the one time a row of history the server has not filed may
-- go.
CREATE TABLE sync_evicting (
    id INTEGER PRIMARY KEY CHECK (id = 1)
);

-- Per table, what the engine forgot of it: `filed`, rows the server had
-- filed, and `unfiled`, rows it had not — lost — since the table was first
-- swept. `unreported`, of those lost, the ones the host has not taken yet,
-- and `unreported_from` / `unreported_to` (unix milliseconds) the span of
-- them, by the policy's age column when it has one, else by when they went.
-- `over`: how many rows the table held over its cap after the last sweep,
-- every row left being one the policy keeps. `swept_at`: when it was last
-- swept (unix milliseconds).
CREATE TABLE sync_evicted (
    relation        TEXT PRIMARY KEY NOT NULL,
    filed           INTEGER NOT NULL DEFAULT 0,
    unfiled         INTEGER NOT NULL DEFAULT 0,
    unreported      INTEGER NOT NULL DEFAULT 0,
    unreported_from INTEGER,
    unreported_to   INTEGER,
    over            INTEGER NOT NULL DEFAULT 0,
    swept_at        INTEGER
);

-- The tables a policy forgets only rows the server filed a while ago from,
-- and since when (unix milliseconds) the engine records when each of their
-- rows is filed: a row with no note and no record was filed before then.
CREATE TABLE sync_watched (
    relation TEXT PRIMARY KEY NOT NULL,
    since    INTEGER NOT NULL
);

-- When (unix milliseconds) the server filed each row of a watched table,
-- kept for as long as a policy waits after it.
CREATE TABLE sync_filed (
    relation TEXT NOT NULL,
    row_key  TEXT NOT NULL,
    at       INTEGER NOT NULL,
    PRIMARY KEY (relation, row_key)
) WITHOUT ROWID;

-- A row once the notes an earlier build left of history rows deleted since
-- were cleared.
CREATE TABLE sync_orphans_cleared (
    id INTEGER PRIMARY KEY CHECK (id = 1)
);
