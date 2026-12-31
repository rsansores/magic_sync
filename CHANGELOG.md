# Changelog

## 0.12.0 — unreleased

Schemas: server 13 (unchanged), replica 6 (unchanged). Protocol 2 (unchanged).
Dashboard contract 2 (unchanged).

- **Records only a replica's present holder may say.** Some records tell how a
  replica is, not what happened: the modules it has, its last report of its
  own health. `Codec::holder_only()` marks their table, and
  `Server::receive_from_former` leaves out a former holder's rows of it, with
  a log. In 0.11.0 one whose version was not older replaced the present
  holder's, and one the present holder never sent was added. Those already
  waiting in the inbox are let go of when it is filed again. `receive` files
  the table as before, and a codec without it is filed as in 0.11.0. The server
  refuses to start when the table is not a record.
  API: `wire::Codec::holder_only` (server).

## 0.11.0 — 2026-12-31

Schemas: server 13, replica 6 (unchanged). Protocol 2 (unchanged). Dashboard
contract 2 (unchanged).

- **The records of a device that was replaced.** When another device takes a
  replica's place under its id, the one it had may still hold records nobody
  else has. `Server::receive_from_former(replica, bytes)` files them as
  `receive` does, and takes nothing else of the upload: rows of settings and
  of tables both sides write, and deletes, are left out, and what it says of
  the replica is not recorded, so the replica is not provisioned again for
  it. The transport is asked nothing: the receipt is answered, encoded, for
  the host to hand to that device alone. What cannot be filed waits in the
  inbox beside what the replica sent, and neither replaces the other or counts
  against its bound.
  API: `Server::receive_from_former`, `run::server::FiledFromFormer` (server).

A host that runs the engine's steps in migrations of its own runs step 13
(`plan::migration(13)`), with the server's processes of the earlier build
stopped; the triggers it printed do not change, and no role needs a new grant
([Upgrading](book/src/guide/upgrading.md)).

## 0.10.0 — 2026-12-29

Schemas: server 12, replica 6 (unchanged). Protocol 2 (unchanged). Dashboard
contract 2 (unchanged: types added, and two counts of `progress` corrected).

- **The counts of one table over a fleet.** `Engine::counts(&mut conn, scope,
  table)` answers, per replica, how many rows of the table it should hold,
  holds, is being sent (`sending`), has still to be sent (`queued`), holds
  only because another row points at them (`referenced`) and has yet to let
  go of (`to_remove`), with the changes not planned yet, and how it is being
  delivered: `Settled`, `Waiting`, `Sending` or `Stalled`. The engine keeps the
  counts as it records what each replica holds (`sync.tally`, written by
  triggers on its own tables), so reading them does not depend on how large the
  table is: over 200 replicas holding 30,000 rows each, 206 ms at worst —
  every row planned and none sent — and 152 to 176 ms otherwise
  (`bench_the_counts_of_a_table_of_30k_rows_over_200_units`, an unoptimized
  build on a 32-core workstation). Only rows set aside are counted one by one:
  with all 6 million of them set aside it took 9.3 s. Planning costs what it
  did: a million rows recorded for 100 replicas take 20 s with the counts and
  without them.
  API: `Engine::counts`, `status::{Counts, TableCounts, Delivery}` (server).
- **Sending in turns.** With `Settings::turns`, the relay sends to a few
  replicas at once, and leaves no more than so many bytes sent and not
  confirmed for each: a large table given to many replicas no longer fills
  whatever holds their messages until they take them. The others wait for a
  turn, first come first served; a turn is over once the replica confirms
  what it covered, and one that leaves what it was sent unconfirmed for
  `Turns::lapse_after`, or that cannot be reached, loses it to the next. One
  whose outbox outgrows its bound while it waits, or in its turn, is
  provisioned again, as one that is away is, and keeps its place; the alarm
  says why its outbox grew. `Turns::small` lets a small change past the queue.
  `None`, the default, sends as before.
  API: `run::server::{Settings::turns, Turns}` (server).
- **A removal is pending until it is confirmed.** `progress` counted a row in
  `to_remove` only until its removal was planned; it now counts it until the
  replica confirms it let go of it, and `row_progress` answers `Leaving` until
  then.
- **A row held through a reference is held.** A row its table's rules do not
  send, which a replica holds because another row it holds points at it, was
  counted in `to_remove` and answered `Leaving` for as long as it stayed. It
  now counts in `should` and `holds`, and answers `Holds`.

A host that runs the engine's steps in migrations of its own runs step 12
(`plan::migration(12)`); the triggers it printed do not change. The step
counts every row recorded once, so it takes a while on a large `sync.held`.
The first relay of this build compares once more the rows held of the tables
other rows point at, to tell apart those held only so, and sends nothing for
it. A host that grants roles table by table grants the engine's role
`SELECT`, `INSERT`, `UPDATE` and `DELETE` on `sync.tally`, `sync.sent` and
`sync.turns` and `USAGE` on the sequence `sync.tally_id_seq`; the role a
replica's uploads are filed with, `INSERT` on `sync.tally`, `SELECT` and
`DELETE` on `sync.sent` and that same `USAGE`; and a role that reads a
status, `SELECT` on `sync.tally`, `sync.turns` and `sync.gone`
([Upgrading](book/src/guide/upgrading.md)).

## 0.9.2 — 2026-12-27

Schemas: server 11, replica 6 (unchanged). Protocol 2 (unchanged). Dashboard
contract 2 (unchanged). API unchanged.

- **Reading what a pass sends no longer costs a part per mirrored table.**
  The statement that reads it, planned anew every pass, named every table
  mirrored, however few had rows to send. Besides what a replica provisioned
  is sent, it now names only the tables the pass has planned rows of: over 56
  tables, opening it went from 24 ms a pass to 0.04, the three short reads
  that ask which tables those are aside. What is sent, and its order, are the
  same.

## 0.9.1 — 2026-12-22

Schemas: server 11, replica 6 (unchanged). Protocol 2 (unchanged:
`proto/sync.proto` gains comments only, the messages are the same bytes).
Dashboard contract 2 (unchanged: descriptions only).

- **Schemas for a host's OpenAPI** (feature `utoipa`). The answers of
  `status` (`Overview`, `Listing`, `States`, `Progress`, `RowProgress`,
  `Health`, `Retention`, `ReplicaOverview`…), of `lifecycle`, `bulk` and
  the wishes derive `utoipa::ToSchema`: a host serves the engine's answers
  as they are, with every type and field described and every field
  required — an absent value is `null`, never left out. A test holds the
  answers the dashboard's fixtures are made of to the schemas.
  A replica's own `ReplicaStatus` and `Evicted`, with every type they
  hold, derive it too, for a host that serves a replica's status.
  API: `ToSchema` on the answers of `status`, `lifecycle`, `bulk` and
  `replica` (`ReplicaStatus`, `Receiving`, `Refused`, `SetAside`,
  `HeldWishes`, `Evicted`) (feature `utoipa`).
- **Answers without the engine's words for what failed.** `redacted()` on
  every answer that can hold them. `WishListing::redacted` cuts the words a
  replica's engine adds to its own reasons (a database's error, a panic's
  message, a decode error), keeping the engine's sentence (`this replica's
  database refuses it`, `its handler panicked`, `this build cannot read the
  row wished`), and keeps every other reason — a handler's own, the host's —
  whole: a handler answers with words for an operator (`Outcome`'s docs say
  so). A replica writes every reason through one type, and words not the
  engine's only after one of those sentences, which are protocol and never
  reworded; the text a replica sends is the same as 0.9.0's. `redacted()` on
  `Overview`, `Listing`, `Health` and `ReplicaOverview` sets every
  `last_error` and `compare_failure` to `None` and every `reason` empty — a
  driver's error, a row's refusal or a failed comparison names tables,
  columns and hosts — and keeps how many failed, and when
  (`compare_failed_at` included): for a server that keeps those words in its
  log. Each field of every type an answer holds is said to carry such words
  or not, with no field left unsaid: one added fails to build until it is.
  API: `status::{Overview, Listing, Health, ReplicaOverview,
  WishListing}::redacted` (server).
- **A testkit** (feature `testkit`, either side). `testkit::messages` are
  the protocol's messages; `testkit::Replica` is a replica written from the
  protocol, in memory, that applies what it is sent and says what it holds
  (`held`, `kept`, `rows`, `digest`), adopting or not, lacking a row or
  not, and says its versions; `testkit::Upload` builds what a replica
  uploads, rows and backlog; `carried` says what a run of messages carried.
  On the server, `testkit::Capture` is a transport that keeps what it is
  handed, and `Replica::sync` runs the server's passes until it has nothing
  more to send, each message applied and confirmed. A test reads and sets
  the engine's own state through it rather than its tables: on the server
  the changes noted (`notes`), the declarations an earlier build left
  (`declared`, `declare_as`, `declared_as_digest`), the digests waiting
  (`digests`), a backlog a replica said (`says_backlog`), the wishes and
  their answers (`wished`, `answer_wish`) and the engine's tables, for a
  test of a role's grants (`tables`); on a replica (`testkit::local`) what
  waits to go up and since when (`waiting`, `waits`, `set_aside`,
  `filed`), writes made as the engine applies or forgets them (`applying`,
  `forgetting`), the last sweep (`swept_at`) and the schema a build left
  (`schema_version`, `claim_schema_version`). The engine's own tests
  hold it to the protocol's golden messages. For tests only: what sets the
  engine's state loses or hides writes on a live database — enable it under
  `[dev-dependencies]`. `testkit::messages` are the protocol's structs, not
  non-exhaustive: a field the protocol adds breaks a literal naming every
  field (`..Default::default()` does not break). It builds with `postgres` —
  a server's tests need no replica's build. `Codec::declared_version` is
  the version of its mapping a codec declares, for a test replica to say
  what its audience declares.
  API: `testkit` (feature `testkit`), `wire::Codec::declared_version`.
- **A replica's own bookkeeping**: `replica::oldest_waiting` — since when
  the oldest change not yet uploaded waits (one set aside not counted) —
  and `replica::unfiled`, which of some rows of a table have a change not
  yet filed by the server, set aside included.
  API: `replica::{oldest_waiting, unfiled}` (replica).
- **One replica's backlog**: `status::backlog_of`, what a replica said it
  holds unsent, judged as the listing judges it, without listing.
  API: `status::backlog_of` (server).
- **The dashboard takes the host's words and judgements.** `translate`
  (the composables and the components) says every message with the host's
  translator, given the keys and their parameters raw; `formats` (`since`,
  `until`, `lasting`) says times in place of `Intl.RelativeTimeFormat`, and
  the sentence functions take them in `Speech`. `useSyncDashboard` takes
  `standings` — where each replica stands, as the host's server judged it,
  ahead of `combine` and the engine — and `counts`, the counters as the
  host's server counted them over every replica. A tile and a cluster carry
  a host's `payload`, and `clustersFrom` makes clusters of places the host's
  server placed, in its order. Every function option takes a getter, as
  before: `translate: () => t`; `translate` and `standings` refuse a bare
  value where it is written, and take a getter or a ref.
  Dashboard API: `translate`, `formats`, `standings`, `counts` options;
  `Formats`, `Standings`, `Placed`, `clustersFrom`; `payload` on `Tile`,
  `Cluster` and `tilesOf`'s options.
- `tests/golden/declared.txt` names the engine's test row by its new path
  (`magic_sync::fixtures::ItemRow`): the internal test fixtures moved from
  `testkit` to `fixtures`, which the public module now names.

## 0.9.0 — 2026-12-20

Schemas: server 11, replica 6 (unchanged). Protocol 2 (a replica of protocol
1 reads every message but a provisioning by adoption, which it is never
sent; `Up.versions` is added without raising it). Dashboard contract 2
(unchanged: fields, types and answers added).

- **Marks, and the life of a replica.** A mark (`Engine::mark`) is a
  snapshot of the server's transactions, kept in `sync.marks` with the last
  number drawn for a note: a change is after it when its transaction
  (`sync.notes.xact`, new) is one the snapshot does not see committed, or it
  is numbered past the mark — never by the clock, which stamps a change when
  its transaction began, nor by the numbers alone, which a transaction still
  running at the mark draws before it. Each replica has a lifecycle beside
  the host's word on whether it is live (`sync.replicas.lifecycle`, `mark`,
  `lifecycle_at`): `pending` — held at a mark before it is live
  (`Engine::hold`), sent nothing; `provisioning` until it confirms its
  snapshot, then `running`; `suspended` (`Engine::suspend`) — sent nothing
  since a mark, what it uploads filed as ever, what it holds kept;
  `forgotten` (`Engine::forget`, or the host letting it go, as before) —
  nothing kept. `Engine::resume` provisions a suspended replica again — or
  one forgotten while the host still counts it live — by adoption, as
  making a held one live does (below); `suspend`, `resume` and
  `forget` take a `Scope`, as the status reads do, in the caller's
  transaction — `READ COMMITTED`: a change of lifecycle waits for a pass
  under way to commit, and the next pass for it (an advisory lock), so no
  pass plans from a snapshot before it for a replica it let go of
  (`hold`, of a replica no pass plans for, waits for no pass, in any
  transaction, and refuses a partition the host's relation does not place
  the replica in). `hold` refuses a mark taken longer ago than
  `Settings::prune_after` (kept in `sync.settings.prune_after`), and — the
  exact rule, never by the clock — one a prune went past: each prune
  records the highest number and transaction of a note it deleted
  (`sync.pruned`), locked against a hold until it commits, and a hold locks
  that row shared until its transaction ends, which no prune waits for — it
  prunes nothing then. A prune runs in a `READ COMMITTED` transaction.
  `resume`, as `forget` and the host letting a replica go, clears how
  sending to the replica went — failures, the last error, the retry time,
  refusals and the heals' backoff. A pending or suspended replica keeps every note of its
  partition — or of none — written after its mark past the prune, done or
  not (but provisionings, and retries of what was set aside), a suspended
  one those not planned when it was suspended too, however long it
  waits: nothing has a time limit or a cap, and the
  engine never forgets a replica by itself. `Engine::retention` lists each
  replica held or suspended with its mark, since when, the notes kept for it
  and their bytes, and how much of it came in the last day; past
  `Settings::retention_alarm` bytes (none by default) its `alarm` is set and
  the watch logs it. A replica's overview says its `lifecycle`,
  `lifecycle_since` and `marked_at`; a status lists a suspended replica, and
  counts what it should hold, as it does every live one — catching up,
  never synced, as one forgotten while the host counts it live. A replica
  held for an audience no longer declared, or whose row the host's relation
  no longer has or places in another partition, is forgotten, as a live one
  is.
  **Behaviour:** a replica a host makes live, or moves to another partition
  while it counts it live, is provisioned whatever its lifecycle — a
  suspended one so moved too.
  Server schema step 8: `sync.notes.xact` (the notes before it take the
  first transaction id: before any mark, with no rewrite of the table),
  `sync.marks`, `sync.pruned`, `sync.replicas.{lifecycle, mark, lifecycle_at}` (a replica
  live is `active`, any other `forgotten`, as one recorded before the relay
  sees it live is), `sync.settings.{retention_alarm, prune_after}`; a host with
  migrations runs `plan::migration(8)` before the triggers' script, and one
  that grants the engine's role table by table grants it `sync.marks` and
  its sequence, and `sync.pruned`, as the rest (a mark reads the notes' sequence, with the
  `USAGE` its triggers need). API: `lifecycle::{Lifecycle, Mark, Retention,
  Retained}`, `plan::Engine::{mark, hold, suspend, resume, forget,
  retention}`, `run::server::Settings::retention_alarm`,
  `status::ReplicaOverview::{lifecycle, lifecycle_since, marked_at}`
  (server).

- **What an audience declares is kept part by part, and a table's codec
  declares its version.** The relay kept a digest of each audience's
  declaration and could tell only that something changed. It keeps the
  declaration table by table beside the digest (`sync.audiences.tables`):
  a database whose engine kept only the digest is taken as it is — the
  same declaration provisions nothing and sends nothing, and is kept part
  by part from then on. `Codec::version` labels how a codec maps a row, a
  version the host raises whenever the bytes a row turns into change
  though its message and columns do not; it is part of the declaration.
  None declared is written as every earlier build wrote the declaration.
  A table that travels as JSON is written without its null columns, its
  members in the order of their names: a replica of every release reads a
  column that is not there as null, and the bytes are the canonical form
  the fingerprints of what was sent are of, so a column added, empty on
  every row, changes no row's bytes (PROTOCOL.md, section 3). No message of
  `proto/sync.proto` has a `map` field, a test says, and the book asks a
  host's messages for the same. Server schema step 9:
  `sync.audiences.tables`; a host with migrations runs
  `plan::migration(9)` before the triggers' script. API:
  `wire::Codec::version`.

- **A deploy that changes the schema sends only what would arrive
  different, and no audience is provisioned again for it.** A declaration
  that changed provisioned every replica of its audience again, every
  table. The relay compares a deploy's declaration with what it last ran
  with, table by table, and notes what each change sends: a table whose
  rows are written otherwise — a column added, a type, its codec or the
  codec's version, the view it is read `from` — is **refreshed**: a batch
  of keys per pass (`Settings::refresh_batch`, 5 000), in the pass's own
  transaction beside the changes it plans, each row encoded again and sent
  as an ordinary row only to a replica whose fingerprint of what it was
  sent differs; resumable, with no sweep, a live change waiting one batch
  at most. A table that only dropped columns is **rebased**: its
  fingerprints taken again, nothing sent. A table whose rule changed, or
  new to the audience, is compared rule by rule for every replica of each
  partition (`reruled`): the rows it now gets sent, the rows it no longer
  does taken back, nothing else. A table no longer held is let go of,
  nothing sent. A table's key that changes, and the replicas' relation,
  liveness or partition, are refused — `Server::new` and `Server::install`
  fail, naming what changed and what to do — unless the audience allows
  it for that deploy (`Audience::allow_full_table`,
  `Audience::allow_reprovision`), which provisions its replicas again; so
  is a change that writes rows otherwise while the fingerprints of what was
  sent are not all taken (`overview.baseline.done`), a deploy that
  changes a declaration the engine kept only as a digest, and a table held
  again after a deploy let go of it (its replicas may hold rows of it only
  a snapshot sweeps). A table new to
  every audience that holds it, installed with rows, no longer provisions
  every replica: its rows are sent by its rule. The batch was measured
  (the book's "Changing the schema without resending"): at 5 000 keys the
  p95 wait of a live edit stays under a second with every row of a wide
  table changed (0.84 s), 10 000 does not (1.2–1.7 s), and no message
  exceeds the transport's limit. **Behaviour: a deploy that changed a
  declaration and expected every replica provisioned again** gets only the
  difference; one that changes a key or the replicas fails to start until
  allowed. Server schema step 9: `sync.notes.audience`,
  the note kinds `refresh`, `rebase` and `reruled`, and `notes_refresh`.
  API: `plan::Audience::{allow_full_table, allow_reprovision}`,
  `run::server::Settings::refresh_batch` (server).

- **A replica says how it maps each table, and is refreshed only at the
  version declared; two builds side by side do not take turns.** A replica
  of an earlier build ignores what it does not know, and would hold less
  than the server records sending it. A replica now says, on its first
  lane with what it applied, the version of each table's mapping (`Up`'s
  new field `versions`, protocol 1 unchanged: a field added; PROTOCOL.md
  5.2 and A.7, and the conformance list) — and says its last applied again
  with its first message once it starts, so a build that maps a table
  otherwise says so at once; one that says nothing is of the empty
  version. A refresh sends nothing to a replica of another version
  than the one declared: it marks what would arrive different
  (`sync.held.lagged`), as it marks a change sent to one; once it says it
  is of the version declared, that table is refreshed for it alone — the
  rows marked, and any whose bytes differ from what it was sent. What a
  replica is sent before it says any version — a new one's snapshot — was
  sent at the version declared then: read at the first it says, or at the
  one declared now, nothing of it goes again (a new replica of the current
  build is not sent its snapshot twice); read at another, all of it does
  once it catches up. Each replica's status lists the tables it maps at
  another version than declared, or holds rows of still to go again
  (`ReplicaOverview::lagging`): a replica that never says versions shows
  every table whose version is declared. `Settings::schema_version` (0 by
  default) is the host's schema version: a relay of a lower one than the
  relay that last ran stands by rather than take the lock — no refresh
  back and forth while two builds run — unless `Settings::allow_rollback`. A replica's main-lane message
  keeps room for the last applied only until it carries it, so the rows
  fill what is left. **Behaviour: a server that declares a
  `Codec::version`** refreshes no replica that does not say it maps the
  table at that version — a replica of an earlier release, or one of the
  host's own that does not send `versions` yet. Server schema step 9:
  `sync.accepted`, `sync.held.lagged` (and the index `held_lagged`),
  `sync.version.schema_version`. API:
  `run::server::Settings::{schema_version, allow_rollback}`,
  `status::{ReplicaOverview::lagging, TableLagging}` (server); the
  dashboard's `ReplicaRow.lagging` and the contract's `TableLagging`.

- **Bulk loads by partition.** `bulk::begin(&mut tx, partition, why)` opens
  a load of one partition at a mark; `Load::held_by(engine, &mut tx,
  replica)` says a replica of it has what the load writes — one not live
  yet is held at the load's mark (`pending`), or keeps an earlier mark it
  is held at; one sent to or suspended is left as it is; `Load::enlist(&mut
  tx)` enlists a `READ COMMITTED` transaction (`sync.bulk`, naming the load
  and the transaction, and the load's advisory lock shared): the triggers
  of every table with the partition column — broadcast, routed, assigned,
  following another or held only as what points at it, but one whose
  columns another table copies — note none of its inserts of a row in the
  load's partition, nor its updates of one there before and after that keep
  the row's key and what it points at, nor its inserts there into a group's
  tables, and record which tables the load wrote (`sync.bulk_tables`). A
  delete, an update of a row's key or of what it points at, a row of a
  table without the partition column, a row that crosses into or out of
  the partition, a group table's update, what a routing view reads, and
  whatever a transaction not enlisted writes — an edit during the load, a
  transaction in flight at the mark — are noted as ever. A `sync.bulk` that
  names no open load, or another transaction, or is set in a transaction
  not `READ COMMITTED`, enlists in nothing: every write is noted, and
  PostgreSQL warns once a transaction. `bulk::finish` closes a load once
  every transaction that wrote in it unnoted ended (it waits); no time
  limit. While a load is open, the changes of its partition after its mark
  are kept past the prune. The relay's first pass that sees it finished
  provisions again every replica of the partition provisioning or running —
  those that hold the load too, from scratch; one held or suspended stays
  so, and is provisioned when it is sent to. A replica of another partition provisioning or running is
  sent only the difference, of the tables the load wrote: one that holds
  rows of the partition gets those that differ from what it was sent
  (a `refresh` for it alone, of the rows of the partition:
  `sync.notes.rows_of`), and one a row of the load's may be given to or
  taken from — assigned, in a group, following a row it holds — has what
  its rules give it compared with what it holds (a `reruled` for it alone:
  `replica_id`), as after a deploy that changes a rule: a note each, planned
  beside the live ones, a batch at a time, resumable.
  `bulk::loads` lists the loads not settled, with who holds each
  (dashboard contract: `Loads`, `BulkLoad`). A load settled longer ago than
  `prune_after` is pruned, and its mark with it, once no replica of its
  partition waits at a mark before it.
  **Behaviour:** before it plans a batch, the relay marks done, unplanned,
  the changes of rows of a partition no replica is sent to in — none
  provisioning or running, in any audience — that no replica holds, has to
  take back or has set aside, of a table broadcast, routed or held only as
  what points at it in every audience that holds it (copied from by none,
  read by no routing view); a provisioning, a change of no partition and
  one of a row assigned, grouped or following another are always planned,
  and a replica held or suspended in the partition keeps them as before.
  Server schema step 10: `sync.bulk_loads`, `sync.bulk_holders`,
  `sync.bulk_tables`, `sync.notes.rows_of`, `sync.bulk_partition()`,
  `sync.bulk_touched()`, `sync.note_partitioned_row()`,
  `sync.note_partitioned_group()`. `Engine::triggers` now prints
  `sync.note_partitioned_row` and `sync.note_partitioned_group` (same
  arguments) for a table, and a group table, with the partition column: a
  host with migrations runs `plan::migration(10)` and writes those triggers
  again in the same migration (`Server::new` refuses until it does; until
  then they note every write), and one that grants roles table by table
  grants every role that writes a mirrored table `SELECT` on
  `sync.bulk_loads` and `INSERT` on `sync.bulk_tables`. API:
  `bulk::{begin, finish, loads, Load, Loads, BulkLoad}` (server).

- **Provisioning by adoption** (protocol 2). A replica that has its
  partition as of a mark — held at it and made live in that partition and
  audience, or resumed from a suspension at it — is provisioned by adoption
  from the mark, once: the snapshot sends whole what changed after the mark
  (a note committed after it, or in a transaction in flight when it was
  taken, of the row or of a parent whose columns it copies; of a replica
  held there, every row of a table whose reach — its rule, its groups, the
  view routing it, the rows pointing at it or that it follows — changed
  since; of a bulk load the replica is not held by and whose mark does not
  see it both finished and settled, every row of its partition of a table
  it wrote, unnoted — and, held there, every row of a table whose reach
  runs through one; of a replica
  suspended there, a note not planned for it by then, or a row the engine
  does not record it holding, confirmed, unrefused and as it encodes it
  now), and names every other row in the new `Table.kept`, as its key and
  its identity. `Codec::identity` says per row what a replica knows it by:
  `Identity::Key`, `Identity::Columns(bytes)` — what a replica that keeps
  rows under names of its own, an ERP applying through its services,
  knows it by — or `Identity::Whole`; a table whose codec has none goes
  whole, as before. The snapshot's end sweeps as ever, a kept row named;
  `sync.held` records every row, a kept one with the fingerprint of the row
  as the server encodes it now (what the replica holds, as it did not
  change: the assumption the initial fingerprints make). The engine's
  replica keeps a kept row it holds live and has not rejected, and rejects
  any other `not held`, which the retry of what it refused sends whole; a
  replica that applies through another system's services (Appendix B)
  adopts it by its identity instead, and applies what comes whole, also
  while it adopts. A message that carries kept rows is of protocol 2, and
  every other still of 1: a replica of protocol 1 is never sent one — one
  whose last upload spoke protocol 1 is provisioned from scratch — and so is
  a replica a provisioning was noted for while it waited (which was lost
  before), or after the adoption was decided (noted beside it). A replica of
  this build says protocol 2 in its uploads, which a server of protocol 1
  waits on: **upgrade the server first**. Whether a note was planned for a
  suspended replica before its mark is now told by the passes
  (`sync.notes.done_by`, a number every statement that marks notes done
  draws from the notes' sequence — a pass, a refresh or rebase ended, the
  changes nobody is owed, what nothing plans any more — so note ids skip
  one each), never by the clock; a pending or suspended replica also
  retains the provisionings noted for it.
  **Behaviour:** a replica resumed, or held and made live, whose codecs
  declare no identity is provisioned whole, as before; with identities, it
  is sent only what changed, and the rest as keys. A replica that lost a
  kept row is set aside for it, not held, until the retry.
  Server schema step 11: `sync.notes.done_by`, `sync.replicas.{adopting,
  protocol}` (every replica known before it speaks protocol 1 until it
  says it applied a message past the last it said), `sync.bulk_loads.{finished_xact, settled_by}` (a load
  is kept past the prune while a replica waits at a mark it may be lacked
  at, of any partition); a host with migrations runs `plan::migration(11)`. API:
  `wire::{Codec::identity, Identity}`; `envelope::PROTOCOL` is 2.

## 0.8.0 — 2026-12-20

Schemas: server 7, replica 6 (unchanged). Protocol 1 (unchanged). Dashboard
contract 2 (unchanged: fields added).

- **Digests are compared apart from the filing that brings them.** The
  server compared what a replica says it holds with what it records inside
  the transaction that filed the upload carrying the digests, reading every
  row it records the replica holding: for a large replica, longer than a
  host lets a filing take. The statement was cancelled, the whole filing
  failed — a timeout is transient, so it was not set aside — and the same
  upload came again, failing the same way, for ever, while the cancelled
  query could go on running in the database. Now the filing only keeps the
  digests (`sync.digests`, the latest of each replica) and reads nothing of
  what the replica holds; the relay compares them beside its passes, a
  replica at a time: it claims them in a short transaction of its own,
  counting the replica as compared, then reads what it holds in a
  `REPEATABLE READ` snapshot, a table at a time in batches of 10 000 keys,
  every statement bounded by what is left of `Settings::compare_timeout`
  (a minute), so the database cancels whatever would outlive it. What is
  compared, and what comes of it, is as before: the same fingerprint, the
  rows the replica refused left out, settings and answers as the server
  holds them (skipped while it keeps uploads of them it has not filed, and
  the answers while a wish the replica holds changed and the change has
  not gone), a
  replica that differs provisioned again — once a day at most — and
  digests compared only as the record stood when they came: not once the
  server sent the replica more, nor once it filed a later upload from it
  that changed what they are compared with — one that let go of a row the
  replica held, refused one, wrote a row of a setting of its own or answered
  a wish (`sync.replicas.held_changes`); any other upload, however often a busy
  replica sends them, leaves them be. Digests dropped so, out of date, are
  counted in the replica's status (`digests_dropped`, and when last):
  a count that keeps rising is a replica never compared; digests replaced
  by later ones are not counted. A comparison that fails or runs
  out of time is logged, shown in the replica's status until a comparison
  reads what the replica holds to the end — digests not due, or dropped
  out of date, leave it shown — and not tried
  again: the digests that come after it are compared once due, ten minutes
  after it at the soonest; nothing the replica uploads waits on it. A
  replica is compared at most once every ten minutes: digests that come
  sooner, or while it is compared, wait until it is due — the latest
  replacing those before, in their place — rather than being lost until
  the next; an upload whose digests name no table the server compares
  leaves those waiting be. With a million rows held, an upload with
  digests files as fast as one without (2 ms), and the comparison takes
  half a second apart.
  **Behaviour: a host's test that files digests and expects the comparison
  done** — a replica provisioned again — calls `Server::compare_now`
  first, as it calls `Server::pass_now` for a pass; so does a host that
  drives the relay with `pass_now` rather than `Server::run`, which no
  longer compares anything when an upload is filed. The comparison holds a
  connection of the server's pool while it runs, beside the passes'.
  Server schema step 7: `sync.digests`, and `sync.replicas.compare_failed_at`,
  `compare_failure`, `held_changes`, `digests_dropped` and
  `digests_dropped_at`; a host with migrations runs
  `plan::migration(7)` before the triggers' script, and one that grants
  the engine's role table by table rather than the schema grants it
  `SELECT`, `INSERT`, `UPDATE` and `DELETE` on `sync.digests` (keeping
  digests replaces those waiting, which reads them). Digests that cannot be
  kept are logged and left out, and hold back nothing else an upload says.
  API: `run::server::Settings::compare_timeout`,
  `run::server::Server::compare_now`,
  `status::ReplicaOverview::{compare_failure, compare_failed_at,
  digests_dropped, digests_dropped_at}` (server).

## 0.7.0 — 2026-12-19

Schemas: server 6, replica 6 (unchanged). Protocol 1 (unchanged). Dashboard
contract 2 (unchanged: a field added).

- **A fingerprint of what each replica was sent of each row.** `sync.held`
  gains `sent_hash`: a 64-bit hash (FNV-1a) of the row's canonical form as
  the relay sent it to that replica — for a table that travels as JSON, the
  object without its `null` members and the rest by name, each value as
  sent; for any other, the bytes sent — set by every send. Nothing that is
  sent changes: the same declaration sends the same bytes, and what the
  engine declares of an audience is written as before, so no replica is
  provisioned again by the upgrade (both pinned by tests: the golden
  messages, and `tests/golden/declared*.txt`). The rows held from before
  have none, and the relay takes theirs itself: a batch of 5 000 per
  transaction, as many between two passes as end within a quarter of a
  second (one, when a batch takes longer), encoded again with the codecs
  the build declares, sending nothing; it goes
  on where it stopped after a restart, never overwrites a send's
  fingerprint, and tries again on its retry timer what it could not encode
  yet (its table not loading, or a send of the row still to go). A row that
  will never have one — its replica of no audience, its key no longer
  parsing, the row gone from the server, or changed with nothing still to
  send it again — is left without, why recorded beside it
  (`sync.held.unhashable`), and counted apart. It is the ground
  a later release stands on to send, after a change of schema, only the rows
  that would arrive different. The book's *How it works* says the canonical
  form byte for byte.
  **Deploy it alone**, with no change to your declarations, codecs or schema
  in the same deploy (the book's *Upgrading*), and let the fingerprints be
  taken: `status::Overview::baseline` (`done`, `hashed`, `missing`, `never`
  by why, `finishes_at`) shows how far the job is, engine-wide; `done` once
  no row that may still have a fingerprint lacks one.
  Server schema step 6: `sync.held.sent_hash` and `sync.held.unhashable`,
  the index `held_unhashed` of the rows without one, and `sync.baseline`; the step counts the rows held
  and indexes them, which takes as long as reading them once. The server's
  processes of the earlier build are stopped before it runs; a host with
  migrations runs `plan::migration(6)`.
  API: `status::Baseline`, `status::Unhashable`, `status::Overview::baseline`
  (server).

## 0.6.0 — 2026-12-01

Schemas: server 5 (unchanged), replica 6. Protocol 1 (unchanged). Dashboard
contract 2 (unchanged).

- **A replica forgets what it no longer needs of its own history.** A
  record a replica writes and the server files — positions, events, sales —
  grew for as long as the replica wrote, and a host that deleted old rows
  itself left each one's note behind (counted as unsent for good) and could
  delete a row the server had not filed. Now a host declares, per table,
  how much the replica keeps — `Settings::evict`, an `Evictions` of `Evict`
  policies: `max_rows`, `max_age` (by a time column, for rows the server
  filed only), a `keep` condition, and which rows may go (`Room::Filed {
  min_filed_age }` — only rows the server filed that long ago, for business
  data; `Room::Any` — the oldest the server has not filed too, for
  telemetry; `Room::AnyWhenCritical` — as `Filed` until the host says
  storage is critical, `Replica::set_pressure(Pressure::Critical)`). The
  replica sweeps as `run` starts, every `evict_every` (15 minutes), on
  `Replica::evict_now`, on a change of pressure, and on `Replica::evict`,
  which waits for it: oldest first in the order rows were inserted, never
  by the clock; in chunks of at most 2 000 rows chosen outside the write
  lock, each its own transaction, the lock let go between them for as long
  as it was held — a host's write waits one chunk at most, in WAL mode (in
  another journal mode the reads choosing them hold writers back too). A
  record pointing at a row goes with it only as its own policy would take
  it; anything else pointing at it keeps it. A table keyed by its rowid
  keeps its newest row, whose key the next insert would reuse. A row forgotten
  is not a delete: nothing goes up for it, its note goes with it, and the
  records pointing at it go with it when they would go too; a row of the
  server's only they kept is let go of. Each row the server had not filed
  is counted in the same transaction and offered to the host's `OnLost`
  (`Evictions::on_lost`), which records it in the engine's transaction:
  taken once. `replica::status` shows what each table forgot (`evicted`),
  and how far over its cap one is whose policy keeps the rest. Only a
  record not keyed by its replica can be declared — nothing the server
  sends or compares, so nothing forgotten comes back, and nothing whose
  deletes go up — and `Replica::new` refuses any other, a table without
  rowid, a policy with no bound, an age column the table lacks and a `keep`
  that does not run.
  **Breaking: history the server has not filed is not deleted.** A record
  not keyed by its replica refuses a delete (an `INSERT OR REPLACE` over one
  included) of a row whose note the server has not answered once the
  replica knows which it is — a host's retention job, or a cascade from a
  parent it deletes, aborts on such a row — and a row deleted leaves no note — the
  triggers change: a host with migrations runs `replica::triggers`' script
  again. `Replica::new` forgets, once, the notes an earlier build left of
  history rows deleted since.
  Replica schema step 6: `sync_evicting`, `sync_evicted`, `sync_watched`,
  `sync_filed` and `sync_orphans_cleared`; a host with migrations runs
  `replica::migration(6)` before the triggers' script, in the same
  migration.
  API: `replica::{Evict, Evictions, Room, Pressure, Lost, OnLost, Swept,
  Evicted}`, `replica::ReplicaStatus::evicted`, `run::replica::Settings::{evict,
  evict_every}`, `run::replica::Replica::{evict, evict_now, set_pressure}`
  (replica).

- **One copy of each row in a store-and-forward transport.** A replica whose
  uplink takes messages while the server is out of reach — a local queue —
  sent every row the server had not answered again every `resend_after`, so
  a month offline left thousands of copies of each one to drain on
  reconnect. `Uplink::send` now answers the transport's receipt for the
  message (`Ok(Some(receipt))`, or `Ok(None)` when it gives none), and
  `Uplink::holds(lane, receipts)` — `None` by default — which of them it
  still holds. A copy due to go again that the transport still holds waits:
  one copy per row, however long offline. One it no longer holds — passed on,
  or lost to a purge — goes again. A copy the server does not answer waits
  twice as long each time it goes again as it was, up to the new
  `Outbox::resend_at_most` (6 hours by default; `Replica::new` refuses it
  under `resend_after`), which bounds the copies of a transport that cannot
  tell. And the answer to the copy before the last forgets the note too,
  unless the row was written since, so a late answer is not wasted. A
  transport must never say it holds a message it lost: that copy would wait
  for good.
  Breaking: an `Uplink` returns `Ok(None)` where it returned `Ok(())`.
  Replica schema step 5: `sync_notes` gains `receipt`, `resends`, `due_at`,
  `prior_upload` and `prior_sent`; a note sent before it goes again
  `resend_after` after its last send, as before. A host with migrations runs
  `replica::migration(5)`.
  API: `run::replica::Uplink::{send, holds}`, `replica::Outbox::resend_at_most`
  (replica).

## 0.5.4 — 2026-11-27

Schemas: server 5, replica 4 (unchanged). Protocol 1 (unchanged). Dashboard
contract 2 (unchanged).

- **A server on another one's engine.** `Server::with_engine` builds a server
  from the engine another server read, over a database its migrations set up
  the same way, without reading the catalog again: `Server::new` checks every
  table against its row, every trigger and every index, which a host that
  starts many servers over identical databases — a test harness, one per
  test — paid every time. Nothing in the database is read; the engine is
  refused unless it was built from the same audiences, replicas and tables.
  API: `run::server::Server::with_engine` (server), `plan::Engine: Clone`,
  `plan::Replicas: PartialEq + Eq`.

## 0.5.3 — 2026-11-10

Schemas: server 5, replica 4 (unchanged). Protocol 1 (unchanged). Dashboard
contract 2 (unchanged).

- **What an audience holds, readable.** `Audience::codecs` answers the
  codecs of the tables it holds, parents first, and each codec says what its
  table is as its row declares it: `table` and `schema`, and on the server
  `reads_from` (the row's `from`) and `depends`. For a host that checks its
  own schema against what the engine reads — that every table a `from` view
  joins in is one whose writes the engine notes — from the audience it
  serves rather than a list of its rows kept beside it.
  API: `plan::Audience::codecs`, `wire::Codec::{table, schema}`,
  `wire::Codec::{reads_from, depends}` (server).

## 0.5.2 — 2026-11-08

Schemas: server 5, replica 4 (unchanged). Protocol 1 (unchanged). Dashboard
contract 2 (unchanged).

- **`Codec::filed`.** What the host files with the rows a replica uploads,
  in the transaction that files them, once the engine wrote them: a running
  total, a row in an index over several tables. It is handed the rows an
  upload writes, as the replica sent them and `place` left them: a record's once; a versioned
  record's or a setting's whenever an upload writes them, an upload
  delivered again and settings restated included; a two-way row's read back.
  Never a row the database refused, nor a delete. It may run again on the
  same rows: only what it writes through its connection is kept once.
  When it fails, or catches a statement's error and leaves the transaction
  aborted, that table's rows are filed one by one, and a row whose `filed`
  fails waits in the inbox with it; a transient failure fails the
  upload, filed again whole. The
  server refuses to start with a `filed` of another row type than its
  codec's, of a table replicas never write, or a second one.
  API: `wire::FiledWith`, `Codec::filed` (server). Recipe: *Something filed
  with every row a replica sends*.
- **A key sent twice, beside a refused row.** Of a key one part of an
  upload carries twice, the server writes the last row that decodes, as one statement
  writes it, now also when another row of the part is refused and the rest
  are written one by one, which wrote the first.

## 0.5.1 — 2026-10-27

Schemas: server 5, replica 4 (unchanged). Protocol 1 (unchanged). Dashboard
contract 2 (unchanged).

- **`#[row(conflict = "…")]`.** A `record` filed into a table partitioned by
  time — natively or as a TimescaleDB hypertable — whose unique indexes must
  hold the partition column: `conflict = "id, taken_at"` is the server's
  `PRIMARY KEY`, and what the record is filed against. The extra columns are
  fields of the row, never NULL, and the host never changes them: the engine
  does not check, and a report with another value is filed as another row. A
  replica's table keeps the key alone, which still names the row everywhere
  else.
  API: `Row::CONFLICT`, defaulting to `Row::KEY`; a row that does not say is
  filed as before. Recipe: *Records kept in a partitioned table*.

## 0.5.0 — 2026-10-26

What a replica can tell about itself. Schemas: server 5, replica **4**.
Protocol 1 (unchanged). Dashboard contract 2 (unchanged).

- **`replica::status`.** Everything a replica records about how its sync
  stands, read from its own database for a screen on the replica: the
  backlog per table (`UpProgress`), since when the server has kept an upload
  unfiled (`unfiled_since`, which a resend does not move), when the
  transport last took a message (`spoken_at`), when the server was last
  heard from, last sent rows that were applied, and last filed an upload
  (`heard_at`, `applied_at`, `filed_at`), where it stands in what the server
  sends (`Receiving`: unprovisioned, following, a snapshot in progress, a
  message missed), whether it applied a message the server has not been
  told of (`unconfirmed`), the rows it refused (`Refused`) and those it
  cannot send (`SetAside`), per table with why, and the wished settings not
  carried out, per table and answer (`HeldWishes`).
- **`ReplicaStatus::standing`.** The status judged in one word, worst first
  (`Standing`): `not_linked`, `awaiting_fix`, `offline`, `not_provisioned`,
  `not_answered`, `resyncing`, `catching_up`, `synced`. `awaiting_fix`,
  `catching_up` and `synced` are judged by the rule the server's dashboard
  judges by — one function, `UpProgress`'s, decides whether a table's rows
  wait — over the half of the facts a replica holds: it cannot see what the
  server has yet to send it. The host says whether its transport is
  connected (`Link`) and how long things may wait (`Waits`, built from the
  replica's `Outbox`: patience never under its `resend_after`).
  `not_answered` needs both an upload unfiled for longer than the patience
  and nothing filed in that time, so a row written faster than the server
  answers is not taken for a server gone quiet.
- **`WishState`** is one type on both sides: `status::WishState` and
  `replica::WishState` are the same, and it orders as declared.
- **Replica schema 4.** `sync_heard` keeps the three times, stamped by the
  database's clock in the transaction a message is acted on in, and
  `sync_notes.first_sent_at` when a note's upload first went. A host with
  migrations of its own runs `replica::migration(4)`; `install` runs it by
  itself. Until a message arrives after the upgrade the times are `None`; a
  note already sent waits since its last send.

## 0.4.0 — 2026-10-24

Where a replica is stuck. Schemas: server 5, replica 3. Protocol 1
(unchanged: fields added). Dashboard contract 2.

- **A backlog is what is owed once its upload is filed.** An upload counted
  the rows it carried as unsent, and the server stored, once it had filed
  them, a backlog that still held them. A backlog now leaves them out, and
  rows only on their way start nothing: the upload that carries them said
  what was owed besides.
- **How long a row has waited.** A replica stamps each note as it is made
  (`sync_notes.noted_at`, by an engine trigger: the host's triggers do not
  change), and its backlog says how long ago each table's oldest row was
  written, as an age (`TableBacklog.oldest_ms`), so the two clocks need not
  agree. A status reads it as `UpProgress::oldest_at`. A row written again
  once its upload was made goes up again when that upload is filed, and has
  waited since that upload, not since its first write: a row written over
  and over is not taken for one that waits.
- **Behind is what waits.** A replica is catching up from its side while a
  row it wrote has waited longer than `Settings::behind_after` (two
  minutes; not zero), or cannot go as it is: rows that flow are younger. A replica of
  an earlier build, which says no age, is judged as before: catching up
  while it says any row has not gone. The answer says which tables wait
  (`UpTable::waits`, each table of `Backlog::tables`), so a dashboard keeps
  no copy of the rule.
- **Keepalive.** `Outbox::keepalive_every` (a minute) takes the place of
  `Outbox::backlog_every`: once nothing has gone up on any lane for so long,
  the replica sends a message on its first lane, its backlog in it, with
  nothing else to say if need be, and every message says the cadence
  (`Up.keepalive_ms`). The server keeps when it last heard from each
  replica, on any lane (`ReplicaOverview::last_heard_at`), and when it last
  filed a row of each table from it (`ReplicaOverview::filed`) — rows filed
  again out of the inbox too, which are not hearing from it. A replica
  refuses a keepalive over a day, which the server takes for none, and an
  `idle` it would sleep past its keepalive by; keep the keepalive well
  under `behind_after`.
- **Silent.** `ReplicaState::Silent`: a replica that said its keepalive and
  has said nothing for `Settings::silent_after_keepalives` (three) times
  that — off, or cut off. After a fix and an unreachable one, before
  catching up; counted (`ReplicaCounts::silent`), listed, and named in
  `Health::silent` — the replicas in that state, as the counts count them
  — which leaves the health healthy, and which the health reads without
  settling every replica's state. A replica that says no
  keepalive, as one of an earlier build, never is: a fleet upgrades over
  days. The relay keeps `behind_after` and `silent_after_keepalives` in
  the database when it takes its lock (`sync.settings`), with when it did,
  and every status judges by them there: a process that only reads a
  status judges as the relay does, and `Server::new` writes nothing. A
  replica heard before the relay took its lock is silent only once it has
  said nothing for its keepalives counted from then: after an outage of
  the server, the fleet is not taken for silent. One state settles every
  replica's, for every read. Its watch warns of a replica as it falls
  silent, not on every pass, and of how many more than it names.
- **What waits for a fix, per replica.** `ReplicaOverview::awaiting_fix`:
  the rows set aside for it until a fix, not those held back behind them,
  the rows it sent that wait in the inbox, and the changes of it alone set
  aside — what makes it `awaiting_fix`, which a dashboard says without
  adding up counts that hold more.
- **Every replica's state at once.** `Engine::states(scope)`: each replica
  of a scope with its audience and its state, worst first, for a map of the
  fleet — some 15 ms over 4000 replicas.
- **The dashboard shows only what waits.** The ready-made `SyncDashboard`
  has counters that filter, a tile per replica worst first (from
  `Engine::states`, passed as `states`), and the replicas that need
  attention, a sentence each; a replica's page says when it was last heard
  and whether what it writes goes up live, its three numbers (to send, to
  confirm, set aside), its checks, and only the tables that wait, both ways
  — under their group's name when the host groups them — every other one,
  up a table whose rows go up live, folded into one line ("2 more tables up
  to date"). With `states`, the replicas that need attention are of every
  replica, not of one page. Its row
  comes from a listing over it alone (`replica`), so a tile of a replica
  on no page at hand opens it all the same. A host places its replicas (`levels`, `placeOf`: the tiles gather in a cluster
  per place, a cluster's header leads a level down, `v-model:level` and
  `v-model:within`), groups its tables (`group`), adds checks of its own
  (`checks`) and more under them (the slot `replica-extra`), and states of
  its own (`combine`), which filter the tiles and, given `states`, which
  holds every replica, the counters count; the counter picked is
  `v-model:state`. With `states`, the replicas that need attention are
  shown a page (`pageSize`) at a time, and the listing only lends them
  their sentences. A replica's sentence follows its state, in the engine's
  order, and says a cause only within the state it explains; "N changes
  wait for a fix" is the engine's figure (`ReplicaRow::awaitingFix`). A
  table up with nothing on its way says *Nothing waiting · last …*, not
  *Live*. Every tile reaches 3:1 against the card, so the default
  `--msd-ok-tile` is a darker green. The Tables tab is called Data.
- **The dashboard's core, for a host's own design system.** Pure functions
  of the answers: a `Tone` per state; `syncCheck` and `checksOf`, the
  engine's check after the host's; `standingOf` with a host's `Combine`,
  for states of its own made from the engine's and its checks; `tallyOf`
  and `countersOf`; `attentionOf` and `lineOf`; `selectedRow`; `tilesOf`,
  `gridOf`, `into` and `levelUnder` for the tiles in clusters; `downOf`,
  `upOf`, `fleetOf`, `drawnOf` and `totalsOf` for the tables both ways
  (`DownFlow`, `UpFlow`, `FleetFlow`), live or stalled, in the host's
  groups; `downChips`,
  `upChips`, `describeFlow`, `describeSettled`, `describeHeard` and
  `lasting` to say them. `useSyncDashboard` takes `states`, `replica`,
  `levels`, `placeOf`, `level`, `within`, `group`, `checks`, `combine` and
  `state` (the state the tiles and the replicas that need attention are
  narrowed to, the host's or the engine's), and answers `tiles`, `grid`,
  `tally`, `attention`, `tables` and `detail`. Every new sentence is in English and Spanish, and
  every new look a variable (`--msd-quiet`, `--msd-off`, `--msd-unknown`,
  their `-soft` tints, `--msd-accent-soft`, `--msd-ok-tile`, `--msd-tile`).

Upgrading: the replica first or the server first, either way. An earlier
replica says no age and no keepalive, and is judged as before but for
silence; an earlier server ignores both.

A status reads `sync.settings` now. Where the roles that read a status are
granted `SELECT` table by table, rather than on the schema, grant it on
`sync.settings` too: a status read without it fails, it does not judge by
defaults. The relay's role writes it (`UPDATE`) when it takes its lock.

### Breaking

- **Server schema 5.** `Server::install` takes the database there; with
  migrations of your own, run `plan::migration(5)`, which adds
  `sync.replicas.last_heard_at`, `keepalive` and `filed`, and
  `sync.settings`. Stop the server's
  processes of the earlier build before the upgrade (*Upgrading*, in the
  book).
- **Replica schema 3.** `replica::install` takes the database there; with
  migrations of your own, run `replica::migration(3)`, which adds
  `sync_notes.noted_at`, the trigger `sync_notes_noted` that stamps it, and
  `sync_spoken`. The triggers `replica::triggers` prints are printed alike.
- **`Outbox::backlog_every` is `Outbox::keepalive_every`,** and
  `Replica::new` refuses one over a day, or not over `idle`.
- **`Settings::behind_after` may not be zero,** which `Server::new` refuses.
- **Dashboard contract 2.** `catching_up` means what waits, not what is on
  its way; `silent` is a state; `ReplicaOverview` says `last_heard_at` and
  `filed` and `awaiting_fix`, `UpProgress` `oldest_at`, each table of a `Backlog` is an
  `UpTable` (the said `UpProgress` and `waits`), `Health` says `silent`, and
  `States` is the answer of `Engine::states`. The dashboard reads contract
  2, and refuses 1.
- **The ready-made dashboard's filters are counters,** drawn by
  `.msd-counter` where they were `.msd-chip`, and a state's colour is its
  tone (`data-tone`) where it was its state (`data-state`): a stylesheet of
  a host's that styled those is restyled.
- **"Silent" is the state alone, in the dashboard.** What it called a
  replica not answering what it was sent is *unanswering*: `silentAfter` is
  `unansweringAfter`, `ReplicaRow::silentFor` is `unansweringFor`,
  `Summary::silent` is `unanswering`, and the messages `mood.silent` and
  `replica.silent` are `mood.unanswering` and `replica.unanswering`; the
  silent state's are new keys, `mood.unheard` and `replica.unheard`, so an
  override written for the old meaning lands on neither. A silent replica
  is said to be silent, not unanswering too.
- The public API adds `Engine::states`, `States`, `StateEntry`, `Silent`,
  `TableFiled`, `UpTable`, `ReplicaState::Silent`, `ReplicaCounts::silent`,
  `Health::silent`, `ReplicaOverview::{last_heard_at, filed, awaiting_fix}`,
  `UpProgress::oldest_at` and server `Settings::{behind_after,
  silent_after_keepalives}`; it renames `Outbox::backlog_every` to
  `Outbox::keepalive_every`, and `Backlog::tables` holds `UpTable`s where it
  held `UpProgress`es.

## 0.3.0 — 2026-10-23

Rows a view places. Schemas: server 4, replica 2 (unchanged). Protocol 1
(unchanged). Dashboard contract 1 (a note kind added).

- **Routed tables.** `sync = "routed(view = v, row = col, replica = col)"`:
  a replica holds a row where a view of the host's pairs the two — in its
  partition, when the replicas are partitioned, which the view says too,
  and which a row with the partition column is of as well. The view decides
  who holds a row, and `active` still which rows travel at all; a pair
  answered twice is owed once. `view` named alone is the one the search
  path finds. `row = (a, b)` names the view's columns of a key of two, in
  key order. `assigned` and `grouped` are such views, and the engine's tests
  hold the two ways to sending alike.
- **What the view reads, read off the catalog.** When the server starts, it
  reads what the view reads where PostgreSQL keeps it (`pg_depend`), column
  by column, through the views it reads and the functions with a
  SQL-standard body (`BEGIN ATOMIC … END`, `RETURN …`) it calls, an
  operator's too. What PostgreSQL ships, and what an extension installed,
  reads no table of the host's, and has to be immutable: `now()`,
  `current_date` or `current_setting()` answer otherwise with no write. A
  view that calls any other function, or one of those that is not
  immutable, or reads a materialized view, a foreign table, a partitioned
  table or a table of an inheritance tree, is refused, naming it; so is one
  that reads a `replica_owned` column of the routed table, whose writes note
  no change of the row, lacks a column the route names, or holds the key in
  another type.
- **Re-routes.** Every table the view reads, but the routed table itself,
  gets four statement-level triggers (`sync_reroute_insert`, `_update`,
  `_delete` and `_truncate`), each noting every partition its statement
  touched once — an update only where what the views read changed, a
  truncate every partition — as a note of the kind `rerouted`. The planner
  asks the view again for every replica of the partition, and sends the
  difference. A change of the routed row is planned by its key, as any
  row's. A view written otherwise provisions every replica of its audience
  again, as a declaration changed. The status lists a parked re-route as
  `NoteKind::Rerouted`.

### Breaking

- **Server schema 4.** `Server::install` takes the database there; with
  migrations of your own, run `plan::migration(4)`, which admits the new
  kind of note and adds `sync.note_reroute()`. The triggers an earlier build
  printed are printed alike: print them again once a table is routed by a
  view.

## 0.2.0 — 2026-10-19

One server, several kinds of replica. Schemas: server 3, replica 2.
Protocol 1 (unchanged). Dashboard contract 1 (fields added).

- **Audiences.** A server serves one kind of replica or several from one
  stream of changes: `Audience::new(name, replicas, codecs)`. Each audience
  holds the tables it declares, each encoded as its own codec says; one may
  hold a part of what another holds, or a table in a shape of its own. A
  table two audiences declare has one trigger, which notes what either
  needs of it, and is planned for each against its own replicas. A replica
  two audiences count live is the first's, unless it is live in the other
  already; an audience renamed takes its replicas over, provisioning them
  again, and one no longer declared lets them go. The wire does not change:
  a replica is the same whatever audience it is of.
- **A row read from a view of its own.** `#[row(from = "schema.view")]`
  reads a catalog row's columns from a view over its table — parent columns
  joined in, rows left out — while the table stays what the row is noted,
  keyed and placed by. The server holds the row to the view when it starts.
- **Copied columns: `depends`.** `#[row(depends = "fk_column")]`: a change of
  the row a foreign key points at is a change of every row pointing at it
  so, sent again by the audience whose row copies the parent's columns,
  and by no other. The parent need not be mirrored: the engine notes it all
  the same.
- **The status by audience.** `Scope::Audience(name)`; every replica in an
  answer, and every table, says its audience (`audience`), and a table two
  audiences hold is listed once for each. The dashboard says the audience
  of each row when there are several.
- **The protocol** describes a replica that applies through another
  system's services (Appendix B): a ledger, apply then record, skip what it
  holds, adopt. `tests/golden/audiences.txt` is what one server sends a
  replica of each of two audiences.

### Breaking

- `Server::new` and `Server::install` take `Vec<Audience<P>>` in place of the
  codecs and the `Replicas`: `vec![Audience::new("registers", REGISTERS,
  codecs())]` is the server of 0.1.
- `Engine::triggers` and `Engine::indexes` take `&[Audience<P>]`.
- `Transport::send` is told the audience: `send(&self, audience, replica,
  message, id)`. `Senders::known` too: `known(&self, audience, replica)`.
- `RowPlace` is no longer `Copy` (it carries its audience's name).
- **Server schema 3.** `Server::install` takes the database there; with
  migrations of your own, run `plan::migration(3)`. Triggers are printed as
  before for a server of one audience: nothing to print again. The replicas
  the engine recorded are taken over by the audience that counts them live,
  which compares its declarations with what 0.1 last ran with, wherever it
  is declared among the audiences: unchanged, nothing is provisioned again.

## 0.1.1 — 2026-10-13

- **A foreign key may carry the partition.** With `partitioned_by(column)`,
  the columns of a foreign key that are that column on both sides say the
  two rows share a partition, not which parent it is: `(company_id,
  region_id)` into `regions (company_id, id)` — how PostgreSQL keeps a row
  from pointing into another partition — points at a region by `region_id`,
  and `follows(region_id)` takes it. A key made only of the partition column
  points at no parent. A parent whose primary key holds the partition column
  — a table partitioned by it — is pointed at by all of them, as before.
  Until now, the server refused to start on either.
  Nothing on the wire or in either schema changes.
- **A replica sets itself up before it knows which it is.** Its triggers
  refuse a write of yours — to the server's tables, or an edit of history —
  only once it runs knowing its id: built with it, or sending or applying a
  message once `Identity` answers. Before that, a placeholder of its own row
  may be written and renamed, with the rows that point at it; a write to the
  server's tables is not noted, and the server's provisioning sets those
  rows straight. Print the replica's triggers again (`replica::triggers`):
  `replica::check` refuses the earlier ones.

## 0.1.0 — 2026-10-13

The first release. `magic_sync` keeps partial copies of PostgreSQL tables on
SQLite replicas and brings back what the replicas write, offline-first: for
every replica the server records what it holds, works out what it should hold,
and sends the difference. Schemas: server 2, replica 2. Protocol 1. Dashboard
contract 1. PostgreSQL 14 or later on the server; Rust 1.85 or later.

### What it is

- **The crates.** `magic_sync` is built for one side: the `postgres` feature
  is the server, the `sqlite` feature a replica, and a build with both (or
  neither) does not compile. `magic_sync_derive` is the derive, re-exported as
  `magic_sync::Row` and `magic_sync::Columns`. `magic_sync_dashboard` (npm) is
  the dashboard for Vue 3, released at the same version: `SyncDashboard`,
  `RowPlaces` for where one row is, `WishList` for the wishes of the
  replicas' settings, and each headless (`use…`) for a host's own components.
- **Tables are declared once**, as the struct that is the row
  (`#[derive(Row)]`): where it lives, which way it travels (`catalog`,
  `record`, `both`), which replicas hold which rows (`broadcast`,
  `assigned`, `grouped`, `follows`, or none: a row goes where a row that
  travels points at it, read from the foreign keys). A misuse is a compile
  error; a table that is not its row, a missing or different trigger, or a
  missing index is refused when the server or a replica starts.
- **Settings and wishes.** A `setting` is a row a replica owns and acts on;
  the server may wish its `#[row(desired)]` columns other values
  (`Server::desire`, `withdraw`, `wishes`). The replica carries each wish out
  once through the host's handler (`run::replica::CarryOut`, `Settings::wishes`) —
  outside any transaction, so it may reach hardware — and answers `applied`
  (the engine writes the row and the answer together), `refused`, `waiting`,
  or `superseded` when `apply = "if_unchanged"` and the setting changed on
  the replica since the wish was based on it. Wishes travel as rows of the
  engine's own two-way table `sync_wishes` (schema step 2 on each side), so
  every guarantee below holds for them. The server files a setting as a
  record, the newer version winning; a replica says its settings and answers
  again whenever a snapshot begins, which the server takes whatever their
  version, and its digests fingerprint them; a snapshot names the settings
  the server records it holding, and the replica deletes those it no longer
  holds — so once the system settles, both sides show the same value, after
  a restore of either too. A handler has `Settings::wishes_timeout` to
  answer; `Wish::new` lets a host test its own. Table names beginning
  `sync_` are the engine's.
- **Codecs.** `Codec::json` (an object of the row's columns, 64-bit integers
  as text) and `Codec::new` (a protobuf message of your own).
- **Runners.** `Server` and `Replica` run what a host builds; the host
  provides the transport (`Transport`, `Uplink`) and what it knows of a
  sender (`Senders`). The steps they are built on are the engine's own.
- **Installation.** The engine's schema is installed by `Server::install` and
  `replica::install`, or written into the host's migrations
  (`plan::migration`, `replica::migration`, `Engine::triggers`,
  `Engine::indexes`, `replica::triggers`); `check` holds a database to exactly
  those.
- **Status.** `status` answers for a dashboard, over a scope, in one
  snapshot: the overview, a paged listing, health, progress, where one row
  is, and the wishes of the replicas' settings (`Engine::wishes`; each
  replica counts its own, and one with a wish it has not answered is
  catching up). Every answer serializes as JSON of a versioned contract.
- **The replica protocol** (`PROTOCOL.md`, `proto/sync.proto`) is written for
  a replica in any language, with test vectors (`tests/golden`) that the
  engine's own replica is held to.
- **The shop** example, a head office and its registers with a page each — a
  footer of each register's the head office may wish another among them — and
  **the book**, which builds it step by step, explains the engine and carries
  the protocol; both sides' API reference is published with it.

### What it guarantees

- No committed change is lost: it is noted in the transaction that makes it,
  recorded with the messages that carry it, and sent until the transport takes
  it.
- A replica converges to what it should hold, never holds a row without the
  rows it points at, and never goes back in time: messages are numbered,
  chained and sealed per epoch, so a gap, a restored replica and a restored
  server are each found out and provisioned again.
- A failure holds back only what it is about. A transient failure (the network,
  the database) waits and retries; a permanent one (a row that does not encode,
  a value a replica refuses) is narrowed to the row, set aside, and retried
  after a deploy. Nobody repairs data by hand.
- What a replica writes is filed under the replica that sent it, whatever the
  rows claim; an upload is answered only once filed, and a replica forgets a
  write only on that answer.
- Progress counts only what a replica confirmed it applied. A row a replica
  did not take because it deleted it and the delete is not filed yet is
  reported held back (`Rejected.held_back`): no fault, no alarm, and sent
  again should the server keep it.
- An hourly fingerprint of what each replica holds catches what nothing
  foresaw.

### The API

`Error::Transport` and `Error::Host` are `#[non_exhaustive]`: build them with
`Error::transport(transient, reason)` and `Error::host(transient, reason)`.
What a host can name on each side is listed in `magic_sync/public-api/`, and
CI holds the crate to it. The API is young and may change before 1.0.
