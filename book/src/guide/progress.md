# Progress and health

Every read here takes a `Scope` — `Scope::Replicas(&[a, b])`, a whole
`Scope::Partition(id)`, every replica of one kind (`Scope::Audience(name)`,
[Several kinds of replica](audiences.md)), or `Scope::All` — and counts only
live replicas. That is how a host shows each viewer their own: a customer of
a multi-customer system gets its partition, an operator gets everything, and
a user who may see some replicas gets the list of those. The engine knows
replicas only by id, and by the audience each is of; put your own names on
them.

Each read is one snapshot: every figure in an answer was true at the same
moment. Called on a connection outside a transaction, a read opens a
`REPEATABLE READ` one of its own; called inside yours, yours must be
`REPEATABLE READ` (or `SERIALIZABLE`), and a read refuses a `READ COMMITTED`
one, which would see each statement's own moment.

Every answer derives `serde::Serialize`: return it from a handler as it is, and
a dashboard reads the JSON. Each carries `contract`, the version of that JSON
(`status::CONTRACT`), and a dashboard refuses an answer of a contract it does
not read.

## The overview: is everything where it should be?

> **You write** (`server.engine()` hands out the engine):

```rust,ignore
{{#include ../../snippets/src/server.rs:overview}}
```

> **What happens:** the overview never counts the rows a replica should hold.
> It reads what the engine records — the changes not yet planned, the messages
> a replica has not confirmed, what is set aside — so it costs a few
> milliseconds for 200 replicas holding 3 million rows while they are caught
> up, and about a fifth of a second at worst, when every row is on its way
> (the engine's `bench_the_dashboard_over_200_units_holding_3m_rows`, on a
> 32-core workstation).
> Whether a replica is synced is exact all the same: a change it lacks is
> either noted and not yet planned, or in a message it has not said it
> applied, or set aside. A test holds the engine to it under a failing
> network: a replica called synced holds exactly what it should.

Its size does not grow with the fleet. Every replica is counted in
`overview.states`, and `overview.replicas` lists the worst of them up to the
limit you pass — those waiting for a fix, then those out of reach, then those
catching up, the longest silent first — with `total` uncut. The rest are a
page away: `engine().listing(&mut conn, scope, Some(ReplicaState::Synced),
Page::new(offset, limit))` lists them in the same order, in one state or in all.
`overview.now` is the server's time when it read: every time in the answer is
the server's, and how long ago one was is measured from it, never from the
reader's clock.

Beside its state, each replica's `lifecycle` says where it is in its life
on the server ([Provisioning a replica](provisioning.md#holding-suspending-and-forgetting-a-replica)):
`provisioning` until it confirms its snapshot, `running`, `suspended` — sent
nothing since `marked_at` — or `forgotten` while you still count it live;
with `lifecycle_since`, since when. One suspended or forgotten is catching
up, never synced: what it lacks waits for it to resume.

A replica is waiting for a fix (`AwaitingFix`) only for what is its own: a
row set aside for it, an upload of its that waits in the inbox, a change of it
alone (its provisioning, say) that the planner set aside. An upload of a
device that was this replica before
([`receive_from_former`](server.md#a-device-that-was-replaced)) counts as its
own here; the log says which of the two sent it (`former`). A change the planner set aside that
may concern every replica is one problem, listed once in the health; each
replica it may concern is catching up on it.

`overview.health` lists what the engine waits on over the scope, cut at the
limit you pass (`total` is uncut): parked notes, rows in quarantine and why,
uploads in the inbox and why, replicas a send keeps failing to. Each means one
of two things — *wait* (the network) or *deploy a fix* (a bug) — and none of
them ever means *go fix the data by hand*. `healthy` is whether nothing waits
for a fix: a replica out of reach is the network's to settle, listed in
`failing` but not unhealthy; what waits for it waits in its outbox (`owed`
on its overview), not on the planner, so `oldest`, the age of the oldest
change not yet planned, does not grow while it is away.
`engine().health(&mut conn, scope, limit)` answers it alone; the server's
runner logs it every few minutes.

`overview.baseline` is how far the relay is in fingerprinting the rows
replicas were sent before the engine kept fingerprints ([How it
works](../how-it-works.md#fingerprints-of-what-was-sent)): `hashed`, the rows it
fingerprinted; `missing`, the rows held without one that may still have
one — at most that many while it goes, exact once it went over them all;
`never`, the rows that never will, by why (`no_audience`, `unparsable_key`,
`gone`, `stale`); `finishes_at`, when it should be done at its pace so far;
and `done`, once none is missing — the rows in `never` do not hold it back.
A row its replica refused is counted nowhere: the engine sends it again
whatever it was sent. It counts every replica's rows, whatever the scope.

## What a replica waiting keeps

A replica held at a mark, or suspended, is sent nothing, and every change of
its partition after its mark — or, suspended, not sent it by then — is kept
for it, however long it waits: the
engine never forgets one by itself. `engine().retention(&mut conn, scope)`
lists each one of the scope, those that keep the most first: its
`lifecycle` (`pending` or `suspended`), `since` when, its `mark` and when it
was taken, the changes kept for it (`notes`) and what they take (`bytes`),
and how many came in the last day (`notes_last_day`, `bytes_last_day`) —
how fast it grows. Past `Settings::retention_alarm` bytes, its `alarm` is
set, and the server's runner logs it every few minutes: for an operator to
resume it or forget it. The engine does neither. A pending replica is not
live, so the overview does not list it; this does.

## How far along one replica is

The overview says *whether*; progress says *how far*: "holds 480 of 500".

```rust,ignore
{{#include ../../snippets/src/server.rs:progress}}
```

> **What happens:** a row counts as held only once the replica *confirmed* it
> applied the message that carried it. Until then it is `in_flight`; a row it
> was sent and should no longer hold is `to_remove` until it confirms it let
> go of it. A row no rule sends it, which it holds because another row it
> holds points at it, is one it should hold. So the
> numbers never run ahead of the replica: "holds 480 of 500" means 480 are on
> it, now. Counting what a replica should hold reads its rules over the
> tables: ask it of a few replicas at a time, not of a fleet.

## One table over the whole fleet

A page about one table — a price list just given to 200 registers — asks how
each of them stands with it:

```rust,ignore
{{#include ../../snippets/src/server.rs:counts}}
```

> **What happens:** the engine keeps these counts as it records what it sends
> and as replicas confirm, so reading them costs the same however many rows
> the table has: a quarter of a second at worst for 200 replicas holding
> 30,000 rows of it each. Only the rows set aside, normally few, are counted
> one by one. They are of what the engine planned: a change it has
> not planned yet is in `pending`, and in no other number until the next pass.

| Figure | Meaning |
|---|---|
| `should` | rows its rules say it should hold: `holds`, `sending`, `queued`, and those set aside that it should |
| `holds` | of those, rows it confirmed it holds, of whatever version |
| `sending` | rows sent, or sent again changed, and not confirmed yet |
| `queued` | rows whose message has not been sent yet |
| `referenced` | rows no rule sends it, held because another row points at them: in no other figure |
| `to_remove` | rows it should no longer hold, until it confirms it let go of them |
| `quarantined` | rows set aside for it until a fix |
| `pending` | changes not planned yet that may change these figures |

`delivery` says how what it is owed is getting there: `Settled`, it confirmed
everything planned; `Waiting`, none of what waits for it has been sent yet, and
on a relay that [sends in turns](server.md#sending-in-turns) its turn has not
come; `Sending`, it is being sent it, or was sent all of it and has not
confirmed it; `Stalled`, sending to it fails, or it stopped confirming and lost
its turn.

Where is one row?

```rust,ignore
{{#include ../../snippets/src/server.rs:row}}
```

## The other direction

On a replica:

```rust,ignore
{{#include ../../../examples/shop/register/src/main.rs:progress}}
```

That is the shop register's "2 receipts not at the head office yet". The
replica tells the server the same, on its main lane, whenever it changes —
with the rows it sends, at once when it starts or empties, and at most every
`Outbox::keepalive_every` while it grows — and how long ago each table's
oldest row was written. The server shows it as the replica's `backlog`, as
of when it was said, each table's `oldest_at` reckoned from that age; a
replica is catching up while a row of it has waited longer than the
server's `Settings::behind_after` (two minutes), or cannot go as it is:
rows that flow are not waiting. Each table says whether its rows wait
(`waits`); of a replica of an earlier build, which says no age, they wait
while any has not gone. Keep `keepalive_every` well under `behind_after`:
a replica that writes nothing else says what waits only that often.

The server answers one replica's backlog alone, as the listing judges it,
with `status::backlog_of(&mut conn, replica)` — for a page about that
replica, without a listing. On the replica itself,
`replica::oldest_waiting(&mut conn)` is since when the oldest change not
uploaded yet waits (one set aside is not counted: it waits for a build, not
for the link), and `replica::unfiled::<R>(&mut conn, &keys)` which of some
rows of a table have a change the server has not filed — a row a screen
marks "not at the head office yet".

## A replica that says nothing

A replica that has sent nothing on any lane for `Outbox::keepalive_every`
(a minute) says it is there, on its main lane, and every message it sends
says how long that is. The server keeps when it last heard from each
replica (`last_heard_at`) and when it last filed a row of each table from
it (`filed`); one that has said nothing for
`Settings::silent_after_keepalives` (three) of its keepalives is `silent` —
off, or cut off, which nothing on the server's side tells apart — and is
listed in the health's `silent`, which leaves it healthy. A replica of an
earlier build says no keepalive, and is never silent. A replica refuses a
keepalive over a day, which the server would take for none, and one its
`idle` would sleep past.

The relay keeps `behind_after` and `silent_after_keepalives` in the
database (`sync.settings`) when it takes its lock, and every status reads
them there: a process that only reads a status judges as the relay does,
whatever settings it was built with. It keeps when it took the lock too,
and a replica heard before then is silent only once it has said nothing
for its keepalives counted from then: after the server was down, the fleet
is not taken for silent. A role that reads a status reads `sync.settings`.

A replica's `compare_failure` says why comparing its digests with what the
server records (see [How it works](../how-it-works.md)) last failed — it took
longer than `Settings::compare_timeout`, or the database failed — and
`compare_failed_at` when, until a comparison reads what the replica holds to
the end: digests not due yet, dropped out of date, or of no table the
server compares, leave it shown. Its
uploads are filed all the same, and its digests are compared again once
due — ten minutes after the comparison that failed at the soonest — the
latest it sent by then.

Digests are compared only as the server's record stood when they came: once
the server sent the replica more, or filed a later upload from it that let
go of a row it held, refused one, wrote a row of a setting or answered a
wish, they are dropped out of date — before they are claimed, as they are
read, or before a difference they showed is acted on — and the next are
compared instead. `digests_dropped` counts them, and `digests_dropped_at`
says when the last were; digests replaced by later ones before they were
compared are not counted. A count that keeps rising is a replica never
compared: one so busy that what the server records of it moves on each time
before its digests are read.

## A replica of another version

A replica's `lagging` lists the tables it maps at another version than its
audience declares ([Changing the schema without
resending](schema-changes.md#replicas-of-another-build)): each with the
version `declared`, the one the replica `said` — none, when it never said
one, and then it maps every table at the empty version — and how many rows
it holds of it are `lagged`, sent while it read the table otherwise or
written otherwise since, which go again once it says the version declared.
A table whose versions match is listed only while rows of it are still to
go again. A replica that never says versions — an earlier build, or one of
the host's own that does not send them yet — is listed with every table
whose version is declared: it is sent no refresh of them. The list does not
change its state. A role that reads a status reads `sync.accepted`.

`engine().states(&mut conn, scope)` answers every replica's state at once,
and nothing else of them: what a map of the fleet colours its tiles by —
some 15 ms over 4000 replicas.
