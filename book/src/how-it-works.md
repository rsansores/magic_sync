# How it works

This chapter explains the engine from the ground up: the idea it rests on,
what a table declares, what happens to a change from the moment it is written
to the moment a replica holds it, how every kind of failure is handled, and
what the host application has to provide. Read it in order; each section
leans on the ones before it.

---

## 1. The idea: compare states, do not replay a log

Most sync engines replay a log. Every change becomes an event, the events are
sent in order, and the replica re-applies them. That design breaks in
familiar ways:

- **A lost or skipped event is a permanent divergence.** If an event fails and
  is skipped, nothing will ever send it again, because the log has moved on.
- **A failing event blocks everything behind it.** Order matters, so one bad
  event stops the queue for everyone (the classic "poison message").
- **Repair is manual.** Someone has to find what was lost and replay it by
  hand.

This engine does not replay anything. For every replica, the server keeps a
record of **which rows that replica holds** (the *held set*). When something
changes, the engine works out **which rows the replica should hold now**
(the *wanted set*) and sends only the difference:

```
send   = wanted − held          (rows to hold, or that changed)
delete = held − wanted          (rows to let go)
```

Then it records the new held set, and the messages that carry the
difference. A change is never "an event that must be delivered"; it is a
reason to compare two sets again. That single choice is what makes everything
else in this document possible:

- A row a replica did not take, or that the replica refused, is not counted
  as held. The next comparison finds it missing and sends it again — **as it
  is then**, not as it was. (A message the transport has not taken yet waits
  as it was written, in the order it was written, until it does; a later
  change to the row follows it.)
- Nothing needs to be replayed in order. If a replica misses messages, the
  next comparison catches it up from the current state.
- Repair is a comparison too. Provisioning a replica from scratch is "compare
  against an empty held set".

Payloads are always rebuilt from the current rows. The engine never stores the
content of a change, only *that* something changed: what it keeps of a message
is the message itself, until the transport has taken it: an outbox, not a log
to replay.

---

## 2. Words

| Word | Meaning |
|---|---|
| **server** | the PostgreSQL database that owns the truth |
| **replica** | a SQLite database that holds a copy of some rows, identified by a UUID |
| **partition** | an optional column that splits rows and replicas into groups no row crosses (for example, one per customer of a multi-customer system). Without one, there is a single partition |
| **mirrored table** | a table that exists on both sides with the same columns |
| **note** | a record, written in the same transaction as a change, that a row (or a group, or a replica) changed |
| **held set** | `sync.held`: which rows each replica holds, according to the server |
| **noted** | the newest note of a row when the version a replica holds was read: which of its changes that version holds |
| **retired** | a row the replica let go of but kept, because a row of its own still points at it |
| **mark** | a snapshot of the server's transactions: a change is after it when the mark did not see its transaction committed |
| **lifecycle** | where a replica is in its life on the server: `pending`, `provisioning`, `running`, `suspended` or `forgotten` |
| **bulk load** | writes of one partition its triggers do not note, by transactions enlisted in it; the replicas of the partition that lack it are provisioned once it is finished |
| **relay** | the server process that turns notes into messages, one at a time per server |
| **transport** | whatever carries messages between server and replicas |

---

## 3. What a table declares

A table is declared once, as the Rust struct that is its row, implementing
[`row::Row`]. The declaration answers two questions.

### Which way does it travel? (`Mirror`)

| `Mirror` | Written on | Travels |
|---|---|---|
| `Catalog` | the server | down to the replicas that should hold its rows |
| `Record` | a replica | up to the server |
| `Both` | both, column by column | the columns the replicas own (`#[row(replica_owned)]`) go up; the rest go down |

### Which replicas hold which rows? (`sync`, for tables that go down)

| `sync` | A replica holds a row when |
|---|---|
| `Broadcast` | the row is in the replica's partition |
| `Assigned(column)` | `column` names the replica |
| `Grouped { members, assigned }` | the row is a member of a group (`members` is a `(group, row)` table) that is given to the replica (`assigned` is a `(group, replica)` table) |
| `Routed { view, row, replica }` | a view of the host's pairs the row with the replica (`view` answers `(row, replica)`, and the partition) |
| `Follows(column)` | the row `column` points at goes to the replica (a table that extends another one) |
| `Referenced` | no rule of its own: it goes wherever a row that travels points at it |

`Referenced` is what keeps a replica consistent. **A row always travels with
the rows it points at**: if a replica is sent an order that points at a
customer, it is sent the customer too, even though customers have no rule of
their own. And a parent is only taken back once nothing the replica still
holds points at it. The engine reads the foreign keys from the database
catalogue, so this needs no declaration: the schema already says it.

### The rest of a declaration

| Declaration | What it is for |
|---|---|
| `table`, `schema`, `key` | where the table lives and its primary key (one or more uuid or integer columns) |
| `#[row(version)]` | for a record a register edits, a column whose value only moves forward (an `updated_at`): the server never files a replica's older report over a newer one. A table the server sends down has none: a replica takes what the server sends, whatever its version |
| `#[row(created)]` | a column written once, never by an update |
| `retired` | the column a replica sets on a row it lets go of but cannot delete, because a row of its own points at it |
| `origin` | for a record: the key column naming the replica that wrote it, so a replica may delete only its own rows on the server |
| `unmirrored` | columns one side has that the row leaves out |
| `active` | a relation (a view) the rows replicas should hold are read through, leaving the others out; the table itself when there is none |

`#[derive(Row)]` turns them into the row's implementation of [`row::Row`]
([The rows](guide/rows.md)), and is the only way to implement it: what it
writes is checked where it is written, and again against the database when
either side starts.

### The codec

A table travels in its own encoding: JSON, an object of its columns
(`Codec::json`), or a protobuf message of its own with a mapping each way
(`Codec::new`). A [`wire::Codec`] erases the row type so the engine can hold
every table in one list. The engine never names a table; it dispatches on the
table name through the codecs.

---

## 4. The life of a change, server to replica

Here is everything that happens when someone renames a product on the server,
until every replica that should hold it holds the new name.

```
 UPDATE products …                          (the host's transaction)
   └─ trigger: INSERT INTO sync.notes        (same transaction: atomic)

 relay pass
   0. observe  (what became of the replicas: live, moved, gone)
   1. record   (one REPEATABLE READ transaction on the relay lock's connection)
        read pending notes ──▶ plan ──▶ load and encode rows, a chunk at a time
        ──▶ per replica: pack into messages, number them
        ──▶ sync.outbox ← the messages;  sync.held ← what they carry;  notes ← done
   2. publish  (no transaction open)
        per replica: its outbox, in order ──▶ transport.send ──▶ out of the outbox

 replica
   apply the message in one transaction ──▶ ack
```

### 4.1 Noting

Every mirrored table has the engine's triggers, as `Engine::triggers` writes
them ([The tables](guide/tables.md)). Every insert, delete, and update that
changes a column the replicas do not own writes a row to `sync.notes`: the
table as the engine knows it (a partitioned table by its own name, not its
partition's), the row's key in the order the row declares it, the columns it
pointed at other mirrored rows with before the change, and the id of the
transaction. A key that changed notes the old key too, in the partition it
was in, and a row that moved to another partition is noted in the one it
left as well. Because
the note is written by a trigger in the same transaction, **no write path can
forget to note**, and a rolled-back change leaves no note. `TRUNCATE` is
refused on a mirrored table, because it would remove rows without a note.

Group tables get a trigger too: a member joining or leaving a group, or a
group given to or taken from a replica, is noted the same way. So does every
table a routed table's view reads — found in the catalog, through the views
and SQL-standard functions it reads — once a statement, once each partition
the statement touched, and only for the columns the view reads; the planner
then asks the view again for every replica of that partition
([Rows a view places](guide/routed.md)). The server refuses to start while a
trigger is missing, disabled, or not as it would write it.

### 4.2 Planning

Before each pass the relay compares the replicas (`Replicas::new` and
`live`) with what it saw last (`sync.replicas.live`, `partition_id`): a
replica that became live, or moved to another partition, is provisioned again
from scratch; one that stopped being live, or is gone, is forgotten — nothing
recorded as held by it, nothing sent it.

The relay reads up to a batch of pending notes, oldest first, in a
`REPEATABLE READ` transaction: the notes, the plan, the rows it loads and
what it records are one snapshot, so a row is never sent as it is after a write the plan did not
see — a parent it now points at left behind. A note this build cannot read (a
later build's) is skipped by the query, and holds back nothing. It reads every
note that is not done, instead of "every note after the last one I read",
because PostgreSQL assigns ids before commit: a transaction that started first
can commit last with a lower id. A cursor would skip it; a "not done" query
never does.

What a replica should hold is the least set of rows closed under three
rules: the rows its tables' rules send it; every row one of those points at
(a parent goes with its child); every row that follows one of those. For the
notes it read, the planner works out how that set moved, around what changed
— never the whole of it but for a replica provisioned from scratch:

1. **Rows in question.** Of the rows a replica holds, those a change may
   have taken out of its set: a changed row its rules no longer send it (a
   `Referenced` or following row: any that changed), the parents a changed
   row pointed at before, rows that cannot go. Then, closed over what they
   point at and what follows them, the rows of its that leaned on those.
   Every row it holds outside them stays as recorded.
2. **What it keeps.** The rows its rules send it; the rows in question that
   a row it holds outside them points at, or that follow one it holds; then,
   a round at a time from the rows the last round added, what those need:
   the parents of a row it lacks or that is in question (a follower points
   at its parent too), and the followers of one it lacks or that is in
   question.
3. **The difference.** What it keeps and lacks — or holds as a version
   older than a change of the batch, or refused — is sent; the rows in
   question it does not keep are taken back.

What a row a replica holds points at is what the version it holds points
at: the row as it is, unless it changed since — then what the first change
after that version recorded it pointed at before, whether that change waits
beyond the batch, is parked, or was planned while the replica kept the older
version for something that still needed it. That version's parents stay as
long as it does. Rows that cannot go (section 4.3) are never kept, nor any
row that points at one; a plan that would send such a row runs again with it
among them, and a row set aside for pointing at one is tried again once that
row changes.

The plan is worked out in the database, in temporary tables of the relay's
connection, set by set, and read a page at a time by what records it: a
plan, however many rows it sends — a snapshot of a large replica, a group of
thousands given to many replicas — is never in the relay's memory whole.
Every note of the batch is planned together, in one plan: a part planned
apart could undo what another sends — take back a parent a child planned
elsewhere still needs.

**What a replica's version holds.** Every plan reads one snapshot of the
database. When a replica is recorded as holding a row, the newest note of
that row the snapshot sees is recorded with it. Writers of one row take
turns on its lock, so a row's notes are numbered in the order its changes
committed: a later note of it is a change the replica lacks, and sends the
row again; an earlier one is a change it holds, and sends nothing. A change
committed *after* the plan read — by a transaction that started earlier,
or took its transaction id first — is never missed, and a change the
replica already received is never sent twice. The numbers are a sequence's,
so a database dumped and restored, or moved to another cluster, keeps
them: its transaction ids start over, and nothing depends on them. (Logical
replication carries no sequences: a database moved by it has them set, as
for every serial column, before its relay runs.)

### 4.3 Loading

Every row the delta sends is read once and encoded once by its codec, however
many replicas get it, in the plan's snapshot, a chunk of rows at a time: what
the relay holds in memory is a chunk, and one message being filled per
replica, however much it sends. Filling many replicas' messages at once, it
ends them early past a bound — never between a table's deletes and its
upserts, which a unique value moving from one row to another needs in one
message. A row that cannot go — it does
not encode, or no message could carry it — is planned around: the plan runs
again with it blocked, so it is not sent, what points at it is not sent
either, and a replica holding an older version of it has that version taken
back with whatever points at it there. A replica never keeps a version the
planner can no longer reason about; each of those rows is quarantined and
comes back once a fix lets it through.

### 4.4 Recording, then publishing

Each replica's rows are packed into messages ([`envelope::Down`]) under the
transport's size limits: parents' rows first, then deletes, children first.
Every message goes out as one [`envelope::ToReplica`], whatever it carries, so
a transport moves bytes and never looks inside. A row too large for any
message is set aside at loading, like one that does not encode (section 6).
Each row travels with its key, so a replica that cannot even decode a row can
still say which one it was.

**Every message is numbered, and chained.** The relay draws one number per
message from a PostgreSQL sequence, and gives them out in the order the
messages go. A sequence never goes backwards and is not rolled back with a
transaction, so no two messages ever share a number. A replica applies
nothing at or below the last number it applied: a message delivered twice
changes nothing. Each message also carries a random *nonce*, and names the
one sent the replica before it, by number and nonce (`previous`,
`previous_nonce`); a replica applies a message only when it follows the last
one it applied, so one that follows a message it never got — lost on the
way, or the replica's database restored from an older copy — is a *gap*: it
applies nothing more until a snapshot begins, tells the server the newest
message it could not follow, and is provisioned again, unless a snapshot
that began after that message is already on its way. Messages carry the
*epoch* too, a random id of the server's installation: a new epoch always
begins with a snapshot.

Every message is sealed for its replica: an HMAC of its replica, epoch,
number and nonce under a secret of the epoch (`sync.epoch`). The replica
gives the seal back, as it came, when it says what it applied, so the
server knows it sent that message. A server database restored from an
older copy numbers again from where the copy left off, but draws other
nonces: its replicas apply none of it, and say what they applied — a
message the server sealed and has no record of sending. The server then
takes a new epoch and provisions every replica again; one restored from
before its last new epoch hears of an epoch it never had, from replicas it
last heard follow its own, and provisions each again. A replica that says
it applied less than it said before was restored itself, and is
provisioned again.

A provisioning (a *snapshot*) sends everything the replica should hold, then an
[`envelope::EndSnapshot`]. On the end, the replica deletes every row of those
tables the snapshot did not name. A snapshot replaces what the replica was
owed: its outbox is dropped when the snapshot is written.

**Recorded before it is sent.** Each message is written to its replica's
outbox (`sync.outbox`) as it is filled, and what it carries is recorded in
`sync.held` with its number, in the same transaction that marks the notes
done. Only once that commits does the relay publish: each replica's outbox,
in order, a message leaving it once the transport took it — up to
`Settings::concurrency` replicas at once, so one slow to take its messages
holds back no other. So the server
decides what a replica will hold before anything goes, and nothing goes that
is not recorded: a relay that dies after the commit loses nothing — whoever
runs the relay next sends the outbox — and one that dies before it sent
nothing. A message keeps its number, and its transport id, however often it
goes; a database restored from an older copy numbers its next messages again,
and each of those has an id of its own (`{epoch}-{sequence}-{nonce}`). What a
message carries is stored once, in `sync.bodies`, however many replicas'
messages carry it — the rows of a change every replica gets are one body —
under each replica's own head and tail: a protobuf message is its fields one
after the other, so the bytes the transport is given are the message's own.

The record transaction runs on the connection that holds the relay's lock. If
that connection is lost, PostgreSQL releases the lock and rolls back the
record together. So a relay that lost its lock can never commit over the one
that took it.

A replica the transport cannot reach keeps its messages in its outbox, in
order, while every other one is sent to: nothing is planned again for it. So
does one that waits for its turn, on a relay that sends in turns.
Should its outbox outgrow `outbox_messages` or `outbox_bytes` behind any
snapshot it begins with, it is dropped and the replica provisioned again
instead — an alarm, in its `last_error`. One that waited for its turn, or had
it, keeps its place (`sync.chains.waiting_since`).

### 4.5 Applying, on the replica, and saying so

The replica applies a message in one transaction ([`replica::apply`]):

- Each row overwrites its copy, except the columns the replica owns, whatever
  its version: the chain orders the server's messages, so the last applied is
  the server's latest, even after a restore or a clock set back.
- A row it had retired is offered again and becomes live.
- A row it is told to let go of is deleted or, if a row of its own still points
  at it, retired (its `RETIRED` column set). A sale keeps its customer. A
  retired row is let go of for good once nothing that stays points at it,
  children first: after the message is applied, in a transaction of its own,
  so a row that cannot go never makes a message run again.

Then it tells the server the last message it applied — its number, its nonce
and the seal it came with. Until it does, what the server recorded in 4.4 is
only *on its way*: every held row remembers the message that carried it, and
counts as held once the replica has acknowledged that message. This is what keeps the progress figures
(section 6) honest: they count what the replica confirmed, never what was
merely sent.

### 4.6 The life of a replica, and marks

A note is never written for one replica: the trigger notes a change once,
for all of them. What changes from one replica to another is whether the
notes are planned for it, and whether they are kept for it
([`lifecycle`](guide/provisioning.md#holding-suspending-and-forgetting-a-replica)):

- `provisioning` and `running` — live as the host says, and sent to: the
  planner plans for it. It provisions until it confirms the end of its
  snapshot, as a filing that judges its uploads already tells.
- `suspended` (`Engine::suspend`) — live, and planned for as no replica: the
  planner sends it nothing, takes nothing back, and reads nothing it holds.
  What it uploads is filed as ever; the way down alone stops.
- `pending` (`Engine::hold`) — not live yet, held at a mark: it has its
  partition as of the mark. Moved out of that partition, or its row gone,
  it is forgotten.
- `forgotten` — nothing kept: what it holds, its outbox and its chain gone,
  as a replica the host stops counting live always was.

A pending or suspended replica keeps, past the prune, every note of its
partition — or of none — written after its mark, done or not (but a
provisioning, or a retry of what was set aside), and a suspended one every
such note not planned by then, as no pass plans for it since; and every
provisioning noted for the replica itself. Whether a note was planned
before the suspension is told by the passes, not the clock: every statement
that marks notes done — what a pass planned, a refresh or a rebase that
ended, the changes nobody is owed, what nothing plans any more — draws a
number from the notes' sequence and marks them with it
(`sync.notes.done_by`), and a pass and a change of lifecycle take turns, so
a pass that planned a note before the suspension — for that replica too —
drew no more than the mark's `noted`, and one after drew past it. The prune
skips them, and nothing else lets go of them but the replica sent to again,
or forgotten. There is no time limit and no cap; `Engine::retention` says
what each keeps, and how fast it grows.

A **mark** (`sync.marks`) is `pg_current_snapshot()` with the last number
drawn for a note, `noted`. A note changed after it when it is numbered past
`noted`, or its transaction (`sync.notes.xact`, `pg_current_xact_id()`) is
one the snapshot does not see — `NOT pg_visible_in_snapshot(xact,
snapshot)` — or it is the transaction that took the mark. Neither the clock
nor the numbers alone would do: `noted_at` is when a transaction began, and
a note numbered before the mark may commit after it. The snapshot is exact
under concurrency; the number covers a database moved to another cluster,
whose transaction ids start elsewhere: a note numbered up to `noted` was
written in the cluster that took the mark, and one numbered past it is
after it, whatever its transaction id.

A hold must not take a mark the prune went past: a note after it, already
pruned, would be missing from the replica held at it. Each prune records how
far it went (`sync.pruned`): the highest number of a note it deleted, the
highest transaction of one of this cluster, and its own transaction. A hold
refuses the mark when the snapshot does not see that last prune committed —
one it sees deleted only what committed before the mark — and a note pruned
is numbered past `noted`, or its transaction may be one the snapshot does
not see (at or past its oldest running, `pg_snapshot_xmin`); never by the
clock. A prune locks that row from before it reads the notes until it
commits, and a hold locks it shared until its transaction ends: the hold
waits for a prune under way and judges what it did, and a prune finding a
hold under way prunes nothing this time. Besides, a hold refuses a mark
taken longer ago than `prune_after`, and one taken in a cluster the database
has left.

**Provisioning by adoption.** A replica made live while held at a mark, or
resumed from a suspension, has what it should hold as of the mark already,
and is provisioned **by adoption** from it rather than from scratch
(`sync.replicas.adopting`, once, by the next pass that provisions it). The
snapshot reads what the replica should hold as any does, in the pass's
snapshot, and sends each row one of two ways:

- **kept** — as its key and its identity, in the message's `kept` rows,
  without loading or encoding more than it fingerprints — when no note of
  the row, nor of a parent whose columns it copies, is one the replica
  keeps (changed after the mark, or not planned for it by then); of a
  replica held at the mark, when what brings the table's rows to replicas
  other than the rows themselves — its groups, the view routing it, the
  rows that point at it or that it follows — did not change since either;
  and, of a replica suspended there, when the engine records it holding the row,
  confirmed in this epoch, not refused or set aside, at its newest note, and
  as it encodes it now (its `sent_hash`). The identity is the codec's
  (`Codec::identity`): the key alone, or what a replica that keeps rows
  under names of its own knows it by;
- **whole**, otherwise — a table whose codec has no identity, a row whose
  identity is `Whole`, a row changed, one the replica is not recorded
  holding.

The end of the snapshot sweeps what it did not name, and a kept row is
named. `sync.held` records every row, kept or whole, with its newest note
and the fingerprint of the row as the server encodes it now: what the
replica holds, since it did not change. A replica that does not hold a kept
row rejects it, not held, and the retry of what it refused sends it whole.
The adoption is let go of with the snapshot written, the mark with it:
what changed after it went whole. Adopting is a message of protocol 2: a
replica whose last upload spoke an earlier one is provisioned from scratch,
and so is one a provisioning was noted for while it waited, or since the
adoption was decided — its digests, a gap, a declaration changed, an
operator — whatever asked: a provisioning noted for a replica to be
adopted is noted beside the adoption's, and two pending make it from
scratch.

### 4.7 Bulk loads, and changes nobody is owed

A [bulk load](guide/bulk.md) (`sync.bulk_loads`) writes one partition
without a note per row. `bulk::begin` takes a mark and opens it; `enlist`
sets `sync.bulk` for a `READ COMMITTED` transaction to the load's id and the
transaction's own (`pg_current_xact_id()`), and takes the load's advisory
lock shared. Every table with the partition column — broadcast, routed,
assigned, following another or held only as what points at it — leaves out
what the load writes there, but one whose columns another table copies
(`from`), whose change is a change of rows that may be anywhere. Its trigger
calls `sync.note_partitioned_row` (the same arguments as `note_row`), which
asks `sync.bulk_partition()` which partition the transaction is enlisted in
— taking the load's lock shared, then reading whether it is open — and
notes no insert of a row in it, nor an update of a row in it before and
after that keeps its key and every column that points at another table;
the first it leaves out, a transaction, it records in `sync.bulk_tables`.
A group's tables call `sync.note_partitioned_group`, which leaves out an
insert there in the same way. A delete, a row crossing into or out of the
partition (noted on both sides, as any move), an update of a row's key or
of what it points at — whose plan looks at where the row was, and at what
it pointed at — what a routing view reads (a note a statement and a
partition), a group table's update, and whatever a transaction not enlisted
writes are noted. So a change another user makes during the load, or one a
transaction still running at the load's mark commits after it, is a note
after the mark, and what the load wrote is not: a replica that holds the
load lacks only those. While the load is open, the prune keeps every note
of its partition after its mark, as for a replica held there; `begin` locks
how far the prunes went (`sync.pruned`) shared until its transaction ends,
as a hold does, so no prune deletes a change after the mark before the load
is seen.

`bulk::finish` takes the load's lock alone — waiting for every transaction
that wrote unnoted — and sets `finished_at`. The relay settles a load in a
pass whose snapshot sees it finished, and so sees all it wrote: in that
pass's transaction, before it reads its batch, every replica of the
partition provisioning or running is noted for a provisioning from scratch.
A replica of another partition, provisioning or running, is owed only the
difference, for each table the load recorded (`Engine::reach`):

- one that holds a row of the table in the load's partition — one a row of
  its own points at, assigned to it, following one it holds — is noted for
  a `refresh` of that table for it alone, of the rows of the partition
  (`sync.notes.rows_of`): a batch of the keys it holds at a time, each row
  encoded again and sent where its fingerprint differs from what it was
  sent, or none was taken
  ([fingerprints of what was sent](#fingerprints-of-what-was-sent));
- one the table's rule may give a row of the load's, or take one from — a
  row assigned to it or held by it as such, in a group given to it or
  given by a group the load added to, following a row it holds — is noted
  for a `reruled` of the table for it alone (`replica_id`): what the rule
  gives it is compared with all it holds of the table, what it lacks is
  sent with what it points at and what follows it, and what it no longer
  should hold is taken back, as after a deploy that changes the rule.

The rules go first, as after a deploy: a refresh waits for the `reruled`
notes of its audience noted before it. Each is planned in the relay's
passes beside the notes that keep coming, and is done, or moves on, in the
transaction of the pass that plans it: a relay stopped in the middle goes on
where it was, and no row is missed or sent twice. Rows of the other
partitions are read only as what the replicas reached hold; none travels
that did not change. A table broadcast or routed reaches no replica of
another partition but one that holds its row, and one held only as what
points at it, none but one that holds it or is sent what points at it. A
replica the load is held by, running, is provisioned too, from scratch; a
replica held (`held_by`, before it is live) or suspended is left as it is,
and provisioned by adoption when it is sent to. A load is finished by a
transaction of its own (`sync.bulk_loads.finished_xact`) and settled by a
pass that draws a number from the notes' sequence (`settled_by`), as a pass
does for the notes it plans: a replica adopted from a mark, that the load
is not held by, and whose mark does not both see the finish committed and
number the settle no later than its `noted`, may lack what the load wrote —
a pass and a suspension take turns, and a load settled before a suspension
provisioned the replica again or noted what it was owed, which it retains.
Of such a load, every row of the load's partition of a table it wrote goes
whole, and so does, for a replica held at its mark, every row of a table
whose reach runs through one it wrote, or of a grouped table whose groups
it wrote; a refresh of the rows of a load's partition retained for a
suspended replica sends those rows whole too. The prune keeps a load while
a replica waits at a mark it may be lacked at.

In the same transaction, before its batch, the relay marks done the oldest
changes pending — as many as a batch — of rows of a partition with no
replica provisioning or running in it, in any audience, whose row no
replica holds (`sync.held`), has to take back (`sync.gone`) or set aside
(`sync.quarantine`): planning them would send nothing. Only the changes of a
table broadcast, routed or held only as what points at it in every audience
that holds it — each partitioned — copied from by none and read by no
routing view: its rows go to the replicas of their partition, and to one
that holds a row pointing at them, which holds them too, and to no other; a
row pointed at later is sent with what points at it. A row assigned, in a
group, or that follows another may travel to a replica of another partition
that holds none of it yet, and is always planned; so are a change of no
partition and a provisioning. A replica of the partition that comes later
is provisioned; one held or suspended there keeps them past the prune, done
or not, as it keeps every change after its mark.

---

## 5. The life of a change, replica to server

A replica writes its own rows (records, and its columns of two-way tables).
A trigger notes each write in the writing transaction (`sync_notes`: one
note per row — the table and the key — counting its writes), so no write path
can forget, and a row written a thousand times is one note. The replica's upward loop gathers
the noted rows **as they are now** — a row edited twice goes up once, with its
last version — into an [`envelope::Up`], and hands it to the host's uplink. A
row that is gone by then goes as its key, but only for a table keyed by its
replica (`ORIGIN`): history a replica pruned before it went up is not the
server's to delete.

Every send of an upload draws a random number of its own, a resend included,
stamped on its notes in the transaction that makes it. The server answers
every upload it filed with a `Filed` message, after its transaction commits,
and the replica lets go of the notes that send carried — a note sent again
since waits for the answer to that send, and a row written since goes up
again, so a late answer never forgets a write it did not carry. An answer
that arrives before the replica recorded the send counts all the same; one
meant for another replica, or for this one before it was restored, names
nothing of its. An upload the server does not answer
goes again after a while — but not while the transport still holds it, when
the transport can say (a local queue that takes messages while the server is
out of reach): a replica offline for a month leaves one copy of each row in
it. A copy the transport no longer holds, passed on or lost, goes again, and
waits twice as long each time it goes unanswered, up to a cap; the answer to
the copy before counts too, unless the row was written since. An upload stays within the transport's size; a row
that can never fit, or that the transport refuses for good, is set aside and
counted in the backlog until the replica runs again — found by sending half of
what was refused, and half again, and blamed only when the transport took some
other message meanwhile; a transport that refuses everything sets nothing aside
and is asked again after a backoff. So the replica always
knows what it wrote that has not reached the server yet.

The same `Up` carries everything else a replica has to tell the server: the
rows it could not take, the last message it applied, and, hourly, its
digests. A replica may split its writes into **lanes** — a table written often
on a stream of its own — and the first lane carries what the engine itself
says.

The server files an upload under **the replica the message came from, and
what the server knows about it**, never what the rows claim:

- a record is kept from its first delivery, or the newest report wins when it
  has a `VERSION`;
- a two-way table takes only the columns the replica owns, and only of a row
  the server has and records the replica holding: an edit of one it forgot
  the replica holds while it provisions it again waits; one of a row it
  deleted or is taking back is dropped, the server's change winning; one of
  a row the replica was never sent is refused — a replica never creates a
  two-way row;
- a catalog is refused, because replicas do not write the server's tables;
- a replica deletes only its own rows, and the server lets go of its copy
  of one only where the replica had applied every message that carried the
  row: otherwise the replica may have taken the row again from a message
  still on its way, and the server's own delete follows it (the protocol,
  [Appendix A.3](protocol.md#a3-how-the-server-files-an-upload-section-7)).

The host passes its own knowledge of the sender as a value of its choosing
(the `P` in `Codec<P>`), and each codec may stamp rows with it.

---

## 6. When something fails

This is the contract the engine is built around:

> **An operator fixes the infrastructure or deploys a fix. Nobody repairs data
> by hand.**

Every failure is one of two kinds ([`Error::is_transient`]):

- **Transient**: the infrastructure failed. The database is unreachable, the
  transport is down, a deadlock happened. Retrying the same work unchanged may
  succeed.
- **Permanent**: the data or the code failed. A row that does not encode, a
  value a constraint refuses, a bug. Retrying unchanged fails the same way.

The transient side is the listed one: an error nobody listed is treated as
permanent, so it is set aside and shows, instead of being retried forever.

**A transient failure stops the pass, and the same pass runs again.** Nothing
is lost: the notes are still pending and nothing was recorded. Order is
preserved because everything waits.

**A permanent failure is narrowed down to what it is about and set aside.**
Nothing else waits for it, and it gets through by itself once the cause is
fixed:

| What fails | What the engine does | How it heals |
|---|---|---|
| Planning, on one note | halves the batch until the failing note is alone, parks it (`parked_at`), and plans the rest | parked notes are unparked when the relay starts (usually after a deploy) and on a timer |
| Encoding a row, on the server | leaves the row out of what is sent and recorded, with every row that points at it there, and **quarantines** them for every replica that was owed them. A replica holding an older copy has it taken back, with what points at it | quarantined rows are noted again when the relay starts and on a timer, as of no transaction — so each goes only where it is missing; a row leaves the quarantine once its replica confirms it holds it, or once it is owed to no one |
| The transport, for one replica — unreachable, refusing a message for good, or not answering within `send_timeout` | that replica waits out a backoff (`sync.replicas`, the refusal in `last_error`); its outbox keeps the message and every one after it, in order; every other replica carries on. An outbox past its bound, or a message refused for good three times in a row, is dropped and the replica provisioned again, with an alarm | sent when its backoff ends |
| A row larger than any message may be | left out at loading and **quarantined**, as one that does not encode | as above, once a fix makes it smaller or the limit larger |
| A replica, taking a row or letting one go | rows refused together are tried one by one, so only the refused row is left out; the replica notes it in the same transaction (`sync_rejections`), with the message that refused it, and reports it in an `Up` before it says it applied that message; the server records the row *refused* — still held for what takes rows back, so a delete still goes, not for progress or digests — and quarantines it. A rejection of a message other than the last that carried the row is ignored | a fix deployed on either side lets the retry through |
| The server, filing an uploaded row or delete | the row, or the delete, is kept **as it came**, bytes and all, in `sync.inbox` (the replica may have let go of it since); the rest of the upload is filed. The inbox keeps one part per row, the newest the replica sent: a later upload of the row takes its place, or drops it once filed, so what is filed again never rolls a row back; what a replaced device sent (`receive_from_former`) is kept beside it, and bounded, apart | filed again when the relay starts and on a timer, a page at a time beside the passes |
| The server, filing an upload as a whole | every row and delete of it is kept in `sync.inbox`, and it is answered, so the replica does not send it again for nothing | as above |
| The server, with a replica's part of the inbox full (`Settings::inbox`) | that replica's uploads that would add to it fail as transient: they wait on the replica, unanswered, with an alarm | filed again, a page at a time beside the passes, once a fix files what is kept; what a sender the host no longer knows uploaded waits `prune_after`, then is dropped with an alarm |
| The transport, losing the last messages it was sent | a replica that leaves them unconfirmed while nothing is sent to it and nothing confirmed by it is provisioned again after `unconfirmed_after`, then after twice as long while it stays silent | by itself |
| Anything nobody foresaw | see below | |

### The backstop: digests

Every so often, each replica reports a **digest** of what it holds of every
table: how many rows, and a fingerprint of their keys (FNV-1a over the sorted
keys; rows it retired or could not take are left out). The server compares it
with what it records the replica holds (leaving out the rows the replica
refused, as it does). It only compares once the replica has applied every message recorded
for it, so a message on its way is never mistaken for drift. If they differ,
the replica is provisioned again from scratch.

Reading what a replica holds takes time — seconds for a million rows — so the
filing of the upload only keeps the digests, and the relay compares them
beside its passes, in a snapshot of its own and no longer than
`Settings::compare_timeout` (a minute): as the record stood when they came,
and not once a message to the replica, or a later upload from it that let go
of a row it held, refused one, wrote a setting or answered a wish, moved it
on: those are dropped, and counted in the replica's status
(`digests_dropped`). A replica is compared at most once every ten minutes:
digests that come sooner, or while it is compared, wait until it is due.
A comparison that runs out of time is logged and shown in the replica's
status (`compare_failure`) until one reads what the replica holds to the
end, and the next digests due are compared instead;
what the replica uploads is filed meanwhile all the same.

So even a failure nobody predicted, or one misclassified as harmless, ends with
the replica holding exactly what it should, without anyone noticing it first.

### Fingerprints of what was sent

The digests compare keys; what a replica holds of each row is not compared.
So that a later release can tell, after a deploy, which rows would arrive
different from what each replica was sent — and send only those — every row
`sync.held` records carries a **fingerprint** of what the replica was sent of
it (`sent_hash`): a 64-bit hash, set by the relay in the same statement that
records the row held, from the message that carries it. It changes nothing
that is sent: the same declaration sends the same bytes with or without it.

The fingerprint is of the row's **canonical form**, which is not always the
bytes on the wire, so that a change of encoding that changes no value — a
column added, empty on every row — changes no fingerprint:

- **A table that travels as JSON** (`Codec::json`): the object the wire
  carries, without the members whose value is `null`, the rest in the order of
  their names, byte by byte; each member written `"name":value` — the name as
  JSON writes a string, the value exactly as the wire wrote it (so a nested
  object keeps its order, and a `null` inside a value stays) — separated by
  `,`, between `{` and `}`, with no whitespace. Since 0.9.0 that is what the
  wire carries, too: `{"id":"7","title":"a"}`, the null `memo` left out, as
  the same row of a build without `memo` is. Before, the wire carried the
  nulls — `{"id":"7","memo":null,"title":"a"}` — and the fingerprint of what
  such a build sent is the same.
- **Any other table** — a protobuf message of the host's (`Codec::new`) — the
  bytes on the wire: protobuf already leaves out a field at its default and
  writes the rest in the order of their tags.

The hash is FNV-1a, 64 bits (offset basis `0xcbf29ce484222325`, prime
`0x100000001b3`), over the canonical form — the same on every platform and
every build — stored as the `BIGINT` of the same 64 bits. FNV is not
cryptographic: it tells a change apart, it does not guard against one made to
collide, which a replica never sends the server anyway.

A database brought to schema 6 holds rows sent before there were
fingerprints. The relay takes theirs itself, beside its passes: a batch of
5 000 rows without one per transaction, between two passes, as many as end
within a quarter of a second at the pace of the slowest so far — one, when a
batch takes longer — in the order of an index of just those rows
(`held_unhashed`). It encodes each row again with the codec the build
declares — the one the replicas were sent with: a build that declares
otherwise provisions them again on its first pass, fingerprints and all —
and records the fingerprint, sending nothing. It assumes what the digests do:
that a replica holds the version the server records it holding. So a row
the replica refused — it holds what the server does not know, and the engine
sends it again whatever it was sent — is left without one, and counted
nowhere; and a row changed since it was sent waits for the send that carries
the change, which fingerprints it, while a plan is still to send it: a change
of it not done yet (parked ones included), its replica's provisioning not done
yet, or the row set aside for its replica. Every row of a replica to be
provisioned again waits as well, changed or not: the provisioning sends it
again, and what the replica holds may not be what this build sends. Where it is (`sync.baseline`) moves
on in the transaction that writes the fingerprints, so a relay stopped
half-way goes on where it stopped, with no row left out and none taken twice;
and it writes only a fingerprint still missing, so it never overwrites a
send's. A row it cannot encode again yet — its table not loading, the row not
encoding — is left without one and counted missing, and tried again when the
relay starts and on its retry timer.

Some rows will never have one, and the job is done without them: it records
why beside each (`sync.held.unhashable`), and the overview counts them apart
(`overview.baseline.never`), each under the first of these that holds:

- **`no_audience`** — its replica is of no audience the build declares, or its
  audience holds no such table: nothing the engine plans sends it.
- **`unparsable_key`** — its key no longer parses as its table's key, or not
  as the engine writes one (its type changed since it was sent).
- **`gone`** — the row is gone from the server, and its replica did not refuse
  its delete: what goes of it is a delete, if anything.
- **`stale`** — it changed since it was sent, and nothing is still to plan it
  again, whether it encodes now or not: the planner sends a row to a replica that holds an older version of
  it only as it plans a change of it, and that change was planned without
  sending it there. It is not sent again until it changes again.

Each is asked again as it is written, so a row that changes while the job
reads it is left to the pass that plans the change. A row sent again leaves
them, fingerprinted by its send; and another sweep — begun while rows are
missing — looks at them all again. The overview shows how far the job is
(`overview.baseline`).

### Progress: what each replica holds, honestly

Every read below takes a scope — some replicas, a partition, or all of them —
and counts only live replicas, so a host shows each audience its own. Each
replica's `lifecycle` is shown beside its state; `Engine::retention` lists
the replicas held or suspended, and what the engine keeps for each.

[`plan::Engine::overview`] answers first whether everything is where it
should be. Per replica, one state:

| State | Means |
|---|---|
| `synced` | it holds what it should, and the server filed everything it last said it wrote |
| `catching_up` | changes are on their way to it (noted and not yet planned, held back by a parked note that may concern it, or in a message it has not confirmed) or from it (its backlog: a row that has waited longer than the server lets it, or cannot go as it is); or it is sent nothing, suspended or forgotten while the host counts it live |
| `silent` | it said how long it stays quiet at most, and has said nothing for several times that: off, or cut off |
| `unreachable` | sends to it fail; it is tried again after a backoff |
| `awaiting_fix` | something of its own is set aside until a fix: a row in quarantine, a parked note owed to it alone, an upload of its in the inbox |

It never counts the rows a replica should hold: it reads only what the engine
records, so it costs little for a fleet — a few milliseconds for 200 replicas
holding 3 million rows, while they are caught up; the rows still on their way
are counted one by one, about a fifth of a second when every replica has all
of them unconfirmed (`bench_the_dashboard_over_200_units_holding_3m_rows`, on
a 32-core workstation) — and it is exact all the same. A change a replica lacks is in one of three places — a note not
yet planned, a message it has not confirmed, or set aside — and each is
recorded. It counts every replica per state and lists the worst up to a
limit; [`plan::Engine::listing`] pages through the rest. Per table, the same
figures over the scope's replicas say which tables are not where they should
be yet. Every read is one snapshot, and carries the server's `now`.

[`plan::Engine::progress`] answers how far along: for a few replicas, per
table:

| Figure | Meaning |
|---|---|
| `should` | rows its rules say it should hold, and those it holds because another row points at them |
| `holds` | rows it should hold and **confirmed** it holds |
| `outdated` | of those, rows changed since (a newer version is on its way or owed) |
| `in_flight` | rows it should hold, sent and not confirmed yet |
| `to_remove` | rows it was sent and should no longer hold, until it confirms it let go of them |
| `quarantined` | rows set aside for it until a fix |

`holds - outdated` of `should` is the replica's progress bar, the way a music
library shows "40 of 500 songs on this tablet". It cannot run ahead of the
replica, because nothing counts until the replica says it applied it.
[`plan::Engine::row_progress`] answers the other question, "where is this
row?": per replica, whether it holds it, holds an older version, has it on
its way, lacks it, is letting it go, or has it set aside.

[`plan::Engine::counts`] answers how one table stands on every replica of a
fleet, without counting its rows: triggers on `sync.held` and `sync.gone`
write each statement's difference to `sync.tally`, by replica, table and
message. A count is their sum, split by what the replica confirmed and what
the outbox still holds. The rows are only ever added, so a pass and a filing
never wait for each other there; the relay sums up the confirmed ones when it
prunes.

The replica answers the opposite direction with [`replica::progress`]: per
table, rows it wrote that are not sent yet, and rows sent the server has not
filed yet. It tells the server the same whenever it changes, and the server
shows it as the replica's backlog.

[`replica::status`] is the rest of what a replica knows of itself, for a
screen on the replica — read from its own database, so it answers when the
server cannot be reached: that backlog, since when the server has kept an
upload unfiled (a resend does not move it), when the server was last heard
from (any message), last sent rows that were applied, and last filed an
upload, whether a snapshot is in progress or a message was missed, the rows
it refused and those it cannot send, and the wished settings not carried
out. `ReplicaStatus::standing` judges it in one word, worst first:
`not_linked`, `awaiting_fix`, `offline`, `not_provisioned`, `not_answered`,
`resyncing`, `catching_up`, `synced` — `awaiting_fix`, `catching_up` and
`synced` by the server's own rule, over the half of the facts the replica
holds: it cannot see what the server has yet to send it, so it may call
itself synced while the dashboard has it catching up, never the other way
about. Whether the transport is connected is the host's to say (`Link`), and
so is how long things may wait (`Waits`); the words on the screen are the
host's too. A server with nothing to send sends nothing, so a
replica that has not heard from it for a while is not, by that alone,
behind.

### What an operator sees

[`plan::Engine::health`] answers what the engine waits on over a scope: how
many notes are pending and since when, the parked notes, the rows in
quarantine and why, the uploads in the inbox and why, and the replicas a send
keeps failing to. Each of these means one of two things: wait (the
infrastructure is down), or deploy a fix (a bug). Never "go fix the data".
When nothing waits for a fix, the engine is healthy — the normal state; a
replica out of reach is listed, and waited for.

---

## 7. Guarantees, and what they rest on

The engine guarantees that:

1. **No committed change is lost.** It is noted in the same transaction, and a
   note is only done in the transaction that records what it asked for and
   writes the messages that carry it, which are sent until the transport
   takes them.
2. **A replica converges to what it should hold.** At-least-once delivery,
   idempotent application, and the digest backstop.
3. **A replica never holds a row without the rows it points at.**
4. **A replica never goes back in time.** The messages of an epoch are
   chained: the replica applies each once, in order, so the one applied last
   is the server's latest.
5. **One failure holds back only what it is about.**

They rest on:

- **One relay at a time.** The server's runner holds a PostgreSQL advisory
  lock while it relays, and records each pass on that lock's connection.
- **A transport that keeps its contract**
  ([the protocol, section 2](protocol.md#2-what-the-transport-must-provide)).
  Without it, a failed message could be retried after the ones behind it, or
  lost until the safety net of section 6 catches it.
- **Transactions.** `record` and `file` run in a transaction (they use
  savepoints); `apply` runs in one so a message applies whole or not at all.
- **A monotonic version column**, on a record a replica edits: the replica
  must stamp it with a clock that never goes behind the value it replaces,
  or its newer report is filed as older and dropped.

---

## 8. What is the host's, and what is the engine's

The host writes its tables, a struct per table, the codec list, where the
replicas are, how bytes travel each way (a [`run::server::Transport`] and a
[`run::replica::Uplink`]), and, when it needs to, what it knows about a
sender ([`run::server::Senders`]). [Build your own](guide/tables.md) walks
through each.

Everything else is the runners' ([`run`]): on the server, the lock, the
passes and their backoff, retrying what was set aside, pruning, the alarms,
filing uploads and answering them; on a replica, applying each message in one
transaction, and the upward loop. The step functions they are built on —
`Relay::record`/`publish`, `replica::apply`, `replica::outbox` and
the rest — are the engine's own: a host drives the engine through the
runners.

---

## 9. The parts

| Module | What it holds |
|---|---|
| [`row`] | a table's declaration (`Row`, `Mirror`, the key and version types), the check of a table against its row, and the writes both sides make: upsert (a record with a version: newest wins), insert-first-wins, retire |
| [`wire`] | the codec: a table's rows encoded as its own message, and applied by the rules its row declares |
| [`envelope`] | the messages between server and replica, their limits, the packer, the fingerprint (the wire is `proto/sync.proto`, and [the protocol](protocol.md) says what a replica in any language must do) |
| [`plan`] | the planner and the notes (server) |
| [`relay`] | one pass (record, then publish), the outbox, parking, quarantine, provisioning a silent replica again (server) |
| [`filing`] | what a replica sends up, filed: its rows, its rejections, its acknowledgement, its digests, its backlog; the inbox (server) |
| [`status`] | what the engine answers about itself: the overview, health, progress, where a row is (server) |
| [`replica`] | applying, sweeping a snapshot, uploading, rejecting, digests (replica) |
| [`dialect`] | the few things PostgreSQL and SQLite spell differently |
| [`run`] | the runners: [`Server`] (the relay under its lock, retries, filing and answering uploads, and the transport it sends through) and [`Replica`] (receiving, and the way up) |

| File | What it is |
|---|---|
| `sql/postgres/` | the server's schema, one step per version |
| `sql/sqlite/` | a replica's schema, one step per version |
| `proto/sync.proto` | the engine's messages, for a replica in another language |

The derive lives in its own crate, `magic_sync_derive`, re-exported as
`magic_sync::Row` and `magic_sync::Columns`.

The crate is compiled for one backend at a time: `postgres` for the server,
`sqlite` for a replica.

---

## 10. How it is tested

- **The planner** is driven by a seeded random walk of writes over a schema
  with every strategy. After each step, every modelled replica must hold
  exactly what its strategies say, and never a row without its parent.
- **Each failure** in section 6 has its own test, against a fake transport and
  a codec with a deliberate bug that a "deploy" fixes.
- **A storm** runs the same walk through the real relay while the transport
  fails a fifth of the sends — some for good — and loses messages; the relay
  dies between its record and its sends, or loses its lock mid-pass; replicas
  take part of what waits for them, die before acknowledging, or are not
  heard. Replicas are modelled from the protocol (`src/model.rs`): epochs,
  chaining and gaps, snapshots, rejections. Each time the system settles,
  every replica holds exactly what the engine records; once the faults stop
  and the fix is deployed, exactly what it should, with provisionings rare.
- **Races and restores**: a transaction that commits after a plan read past
  it, a pass recorded and never sent, a lock lost mid-pass, a send cut short
  before a row leaves the replica's scope, a message lost, a server or a
  replica restored from an older copy.
- **The replica side** runs on SQLite: messages from the past, rows it cannot
  decode, tables it does not have, digests.

Run them with `cargo test -p magic_sync --features postgres` (PostgreSQL
through `DATABASE_URL`; each test gets a database of its own) and
`cargo test -p magic_sync --features sqlite`.

[`row::Row`]: api/server/magic_sync/row/trait.Row.html
[`wire::Codec`]: api/server/magic_sync/wire/struct.Codec.html
[`envelope::Down`]: https://github.com/rsansores/magic_sync/blob/main/magic_sync/proto/sync.proto
[`envelope::EndSnapshot`]: https://github.com/rsansores/magic_sync/blob/main/magic_sync/proto/sync.proto
[`envelope::ToReplica`]: https://github.com/rsansores/magic_sync/blob/main/magic_sync/proto/sync.proto
[`envelope::Up`]: https://github.com/rsansores/magic_sync/blob/main/magic_sync/proto/sync.proto
[`replica::apply`]: https://github.com/rsansores/magic_sync/blob/main/magic_sync/src/replica.rs
[`filing::file`]: https://github.com/rsansores/magic_sync/blob/main/magic_sync/src/filing.rs
[`Error::is_transient`]: api/server/magic_sync/enum.Error.html#method.is_transient
[`plan::Engine::overview`]: api/server/magic_sync/plan/struct.Engine.html#method.overview
[`plan::Engine::health`]: api/server/magic_sync/plan/struct.Engine.html#method.health
[`plan::Engine::progress`]: api/server/magic_sync/plan/struct.Engine.html#method.progress
[`plan::Engine::counts`]: api/server/magic_sync/plan/struct.Engine.html#method.counts
[`plan::Engine::listing`]: api/server/magic_sync/plan/struct.Engine.html#method.listing
[`plan::Engine::row_progress`]: api/server/magic_sync/plan/struct.Engine.html#method.row_progress
[`plan::Replicas`]: api/server/magic_sync/plan/struct.Replicas.html
[`replica::progress`]: api/replica/magic_sync/replica/fn.progress.html
[`replica::status`]: api/replica/magic_sync/replica/fn.status.html
[`run::server::Transport`]: api/server/magic_sync/run/server/trait.Transport.html
[`run::replica::Uplink`]: api/replica/magic_sync/run/replica/trait.Uplink.html
[`run::server::Senders`]: api/server/magic_sync/run/server/trait.Senders.html
[`run`]: api/server/magic_sync/run/index.html
[`row`]: api/server/magic_sync/row/index.html
[`wire`]: api/server/magic_sync/wire/index.html
[`envelope`]: api/server/magic_sync/envelope/index.html
[`plan`]: api/server/magic_sync/plan/index.html
[`relay`]: https://github.com/rsansores/magic_sync/blob/main/magic_sync/src/relay.rs
[`filing`]: https://github.com/rsansores/magic_sync/blob/main/magic_sync/src/filing.rs
[`status`]: api/server/magic_sync/status/index.html
[`replica`]: api/replica/magic_sync/replica/index.html
[`dialect`]: https://github.com/rsansores/magic_sync/blob/main/magic_sync/src/dialect.rs
[`Server`]: api/server/magic_sync/run/server/struct.Server.html
[`Replica`]: api/replica/magic_sync/run/replica/struct.Replica.html
