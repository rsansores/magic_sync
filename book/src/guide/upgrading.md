# Upgrading

Two things outlive a build of `magic_sync`: the engine's tables in each
database, and the protocol the server and its replicas speak. A release says
in its changelog when it changes either, and what follows is how each
changes without losing anything.

## The engine's schema

Each side's database holds the engine's own tables at a version of that
side's own: [`SERVER_SCHEMA_VERSION`] for the server's, and
[`REPLICA_SCHEMA_VERSION`] for a replica's. They count different steps and
move independently: a release that changes only the server's tables leaves the
replicas' version where it was, and the other way round. A build runs against
a database at its own version only: `Server::new` and `Replica::new` refuse
any other, naming both.

A release that changes one side's tables raises that side's version and
brings the step from each earlier version with it: one script per version, applied in
order, in one transaction — never edited once released. So the engine's
tables move forward one step at a time, and never back: a database a later
build upgraded is refused by an earlier one rather than misread.

- **Without migrations of your own**, starting the new build is the upgrade.
  `Server::install` brings the server's database from whatever version it is
  at to this build's, in one transaction and one process at a time (an
  advisory lock), before the server starts; `replica::install` does the same
  on a replica, in one transaction.
- **With migrations**, the upgrade is a migration of yours that runs the
  release's step: [`plan::migration`]`(n)` on the server, [`replica::migration`]`(n)`
  on a replica, for version `n` — each also records the version, and your
  first migration ran step 1: the changelog names the step. Print the triggers again
  ([The tables](tables.md)) in the same migration: a release may write them
  differently, and the server refuses to start while one differs.

On the server, stop every process of the earlier build before the database
is upgraded, then start the new one: a process keeps running against the
tables it started with, and does not know what the step changed. The
replicas keep working meanwhile — they are built to be offline — and catch up
when the server is back.

Each replica upgrades its own database when its new build starts, whenever
that is: a fleet is never upgraded at once, and does not need to be.

### 0.9.0: the declaration kept part by part

Schema 9 keeps what each audience declares part by part, table by table,
beside the digest the relay compared until now (`sync.audiences.tables`):
what a later deploy's declaration is compared with, to tell what changed of
which table. The step adds the column; the first relay of the new build
whose audience declares what the digest says keeps the parts, and provisions
nothing — the same declaration, kept another way, is never a change.

A table that travels as JSON is written without its null columns: a
replica of every release reads a column that is not there as null, so
nothing changes for one, and the fingerprints of what was sent are of that
form already ([How it works](../how-it-works.md#fingerprints-of-what-was-sent)).

A deploy that changes a declaration no longer provisions the audience's
replicas again: it sends what would arrive different ([Changing the schema
without resending](schema-changes.md)). That needs what the relay kept of
the declaration it last ran with, and the fingerprints of what was sent:

- **Deploy 0.9.0 with the declarations, codecs and schema the engine last
  ran with**, as 0.7.0 was. A database whose engine kept only a digest, and
  a deploy that also changes the declaration, is refused — the server cannot
  tell what changed — unless the audience allows its replicas provisioned
  again (`Audience::allow_reprovision`). The first relay of 0.9.0 keeps the
  declaration part by part; the next deploy may change it.
- **A change that writes rows otherwise waits for the fingerprints**: the
  server refuses to start on one while `overview.baseline.done` is false.
  A database where 0.7.0 ran its job to the end, or one with nothing
  replicated yet, has them all.
- A change of a table's key, or of the replicas, is refused unless allowed
  by name (`Audience::allow_full_table`, `Audience::allow_reprovision`):
  remove the call once the deploy ran.

The step also adds `sync.notes.audience` and the note kinds `refresh`,
`rebase` and `reruled`, with an index of them (`notes_refresh`);
`sync.accepted`, what each replica says of the version of each table's
mapping; `sync.held.lagged`, with an index of the rows marked
(`held_lagged`); and `sync.version.schema_version`, your
schema's version the relay last ran with. A role granted table by table
needs `SELECT`, `INSERT`, `UPDATE` and `DELETE` on `sync.accepted`, and
one that files uploads `SELECT` on `sync.audiences`; one that reads a
status, `SELECT` on `sync.accepted`.

A replica of 0.9.0 says, with what it applied, the version of each
table's mapping ([Changing the schema without
resending](schema-changes.md#replicas-of-another-build)); one of an earlier
release says nothing, and is of the empty version: as long as you declare
no `Codec::version`, nothing changes. Declare one, and a replica that does
not say it — an earlier build of ours, or a replica of your own that does
not send `versions` yet — is sent no refresh of that table until it does.
Give each build [`Settings::schema_version`](schema-changes.md#two-builds-at-once)
before a deploy that runs two side by side.

### 0.7.0: the fingerprints of what was sent

Schema 6 gives every row the server records a replica holding a
fingerprint of what it was sent ([How it
works](../how-it-works.md#fingerprints-of-what-was-sent)). The step adds a
column, builds an index of the rows held and counts them, in one
transaction that holds `sync.held` meanwhile — the relay and the filing of
what replicas send wait for it — for as long as reading those rows twice
takes. The rows sent before have none; the
relay takes theirs beside its passes, sending nothing, and the overview shows
how far it is (`overview.baseline`). Nothing a replica is sent changes.

Deploy 0.7.0 alone: with no change to your declarations, your codecs or your
schema in the same deploy. The fingerprints are taken with the codecs the
build declares, as what the replicas hold was sent: a change to how a codec
encodes a row that the declarations do not show — a mapper changed, its
message the same — would fingerprint the new encoding for rows the replicas
hold in the old, and a declaration changed provisions every replica of its
audience again. A later release compares the fingerprints to send only the
rows that would arrive different, and relies on them being taken first: wait
until `overview.baseline.done`. The rows counted in `overview.baseline.never`
— a replica of no audience, a key that no longer parses, a row gone from the
server, a row changed and not to be sent again — never will be, and do not
hold it back.

### Server schema 8: marks, and the life of a replica

Step 8 adds the transaction of each note (`sync.notes.xact`, without
rewriting the table: the notes before it take the first transaction id, as
written before any mark), the marks (`sync.marks`), and each replica's
lifecycle (`sync.replicas.lifecycle`, `mark`, `lifecycle_at`): a replica not
live is `forgotten`, as it was, and every other is sent to as before. A host
that grants the engine's role table by table grants it `SELECT`, `INSERT`,
`UPDATE` and `DELETE` on `sync.marks`, and `USAGE` on its sequence, and
`SELECT` and `UPDATE` on `sync.pruned` (how far the prunes went), as on the
rest: a mark reads the notes' sequence with the `USAGE` its triggers already
need. A change of lifecycle runs in a `READ COMMITTED` transaction, and
waits for a pass under way to commit; so does a prune, now. The relay keeps
its `prune_after` in `sync.settings`, where a hold reads it.

### Server schema 10: bulk loads

Step 10 adds the bulk loads (`sync.bulk_loads`, `sync.bulk_holders`, and
`sync.bulk_tables`, the tables each wrote unnoted), `sync.notes.rows_of`,
and the functions `sync.note_partitioned_row` and
`sync.note_partitioned_group`, which the trigger of a table with the
partition column — but one whose columns another table copies — and of a
group table with it now call instead of `sync.note_row` and
`sync.note_group`, with the same arguments: write the triggers again as
`Engine::triggers` prints them, in the migration that runs the step;
`Server::new` refuses to start until they are, and `Server::install` writes
them. Until then they note every write, as before. A host that grants roles
table by table grants every role that writes a mirrored table `SELECT` on
`sync.bulk_loads`, which the triggers read, and `INSERT` on
`sync.bulk_tables`, which they write; the one that runs loads `SELECT`,
`INSERT` and `UPDATE` on `sync.bulk_loads` (and `USAGE` on its sequence),
`INSERT` on `sync.bulk_holders`, and what a mark and a hold need (a load
begins as a hold does, locking `sync.pruned` shared); the engine's role all
four on the three, as on the rest. The relay now marks done, unplanned, the
changes nobody is owed ([Bulk loads](bulk.md#changes-nobody-is-owed)).

### Server schema 11: provisioning by adoption

Step 11 adds who planned each note (`sync.notes.done_by`, the number its
pass drew; the notes planned before it have none, as planned before any
mark), and per replica how it is to be provisioned next
(`sync.replicas.adopting`) and the protocol its last upload spoke
(`sync.replicas.protocol`: every replica known before the step is taken
to speak protocol 1 until it says it applied a message past the last it
said), and how each bulk load ended
(`sync.bulk_loads.finished_xact`, `settled_by`: a load finished or settled
before the step counts as one a replica at any mark may lack). Nothing
changes for a replica until it is resumed, or held and made live.

### Server schema 12: counts kept, and turns

Step 12 keeps how many rows of each table each replica holds and has yet to
let go of (`sync.tally`), written by triggers on the engine's own tables —
not on yours: the ones you printed do not change — and which rows are held
only because another points at them (`sync.held.referenced`). The step counts
what is recorded already, reading `sync.held` whole once. The first relay of
the new build plans once, for each audience, the rows held of the tables other
rows point at, to mark those: it sends nothing for it, and until it is done
such a row still reads as one the replica should not hold.

It adds the size of each message waiting (`sync.outbox.size`), since when a
replica waits for its turn (`sync.chains.waiting_since`), and two tables
only a relay that [sends in turns](server.md#sending-in-turns) writes to:
`sync.sent` and `sync.turns`.

A host that grants roles table by table grants:

- the engine's role, `SELECT`, `INSERT`, `UPDATE` and `DELETE` on `sync.tally`,
  `sync.sent` and `sync.turns`, and `USAGE` on the sequence
  `sync.tally_id_seq`;
- the role your `Senders::filing` transactions run as, `INSERT` on
  `sync.tally`, `SELECT` and `DELETE` on `sync.sent`, and `USAGE` on
  `sync.tally_id_seq`: filing what a replica confirms changes what is counted;
- a role that reads a status, `SELECT` on `sync.tally`, `sync.turns` and
  `sync.gone`.

### Server schema 13: what a former holder sent

Step 13 tells apart, in the inbox, what a [replaced
device](server.md#a-device-that-was-replaced) sent from what the replica did
(`sync.inbox.former`), and builds the inbox's unique index again with it.
What the inbox keeps already is the replicas' own. The triggers you printed do
not change, and no role needs a new grant.

## Your declarations

What decides which rows each replica holds, and what a row carries, is
yours: per audience, the replicas' relation, and per table its key, its
`sync` rule, the tables it points at, its groups, its columns and their
types, the view it is read `from`, the columns it `depends` on, its codec
and the codec's version — and for a table routed by a view, what the view
reads, and how it and every view and function it reads through are written.
The relay keeps them per audience, table by table (`sync.audiences`); the
first pass of a build whose declarations of an audience differ sends only
what would arrive different — the rows a rule now sends and the ones it no
longer does, the rows whose bytes a new column, type, codec or mapping
changed — and lets go of what it kept of a table the audience no longer
holds. A change of which row is which — a table's key, the replicas
themselves — is refused unless you allow it for that deploy, and then
provisions every replica of the audience again: [Changing the schema
without resending](schema-changes.md) says what each change sends, and
what to prefer. A change to how a codec maps a row that leaves its message
and columns alone is not seen unless you raise the codec's version
([`Codec::version`](codecs.md#the-version-of-a-mapping-codecversion)).

On a replica, what it wrote of a table its build does not send up — one
that no longer goes up, or not yet, after a rollback — stays, set aside and
counted in the backlog, and goes up once a build that sends it runs: rolling
a replica back and forward again loses none of its writes. An earlier build
keeps the note triggers a later one wrote for a table it does not know, so
what the host writes there while it runs is noted too. A table that no
longer travels for good keeps them as well: drop its `sync_note_…` triggers
in a migration of yours.

## The protocol

Every message carries the protocol it speaks, [`PROTOCOL`]: a new kind of
message, a field whose meaning changes, or a new field a side of an earlier
version would act wrongly on by ignoring it, raises it; any other new field
does not ([the protocol, section 4.0](../protocol.md#40-the-protocol-version)).
0.9.0 speaks protocol 2, for kept rows; the versions a replica says of its
tables (`Up.versions`) and a JSON column left out when null are read rightly
by a side that predates them, and raise nothing.

The server stamps each message with the earliest protocol that reads it,
so a replica of an earlier build waits only for what it cannot read: of
protocol 2, only a provisioning by adoption, which the server sends to no
replica whose last upload spoke protocol 1. A replica says the protocol it speaks in
every upload, which a server of an earlier one waits on: from protocol 1 to
2, upgrade the server first.

A side that receives a message of a later protocol than its own does not act
on it: a replica leaves it unacknowledged, and everything behind it waits
until the replica is updated; the server answers a replica's upload with an
error, and the replica sends it again until the server is updated. Nothing is
lost either way, and the order of the upgrade only decides which direction
waits. A release that raises `PROTOCOL` says in its changelog which side to
upgrade first.

## The dashboard

`magic_sync_dashboard` reads the JSON the engine answers, of the version it
carries (`status::CONTRACT`), and refuses another rather than draw it wrong.
The crate and the package are released together, at the same version:
upgrade them together.

[`SERVER_SCHEMA_VERSION`]: ../api/server/magic_sync/constant.SERVER_SCHEMA_VERSION.html
[`REPLICA_SCHEMA_VERSION`]: ../api/replica/magic_sync/constant.REPLICA_SCHEMA_VERSION.html
[`plan::migration`]: ../api/server/magic_sync/plan/fn.migration.html
[`replica::migration`]: ../api/replica/magic_sync/replica/fn.migration.html
[`PROTOCOL`]: ../api/server/magic_sync/envelope/constant.PROTOCOL.html
