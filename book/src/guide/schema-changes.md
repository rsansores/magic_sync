# Changing the schema without resending

A deploy that changes a mirrored table — a column added or dropped, a type,
a codec, a rule — sends each replica only what would arrive different from
what it holds. No replica is provisioned again for it, no table travels
whole unless every row of it changed, and nothing is swept. Only a change of
which row is which — a key, the replicas themselves — cannot be sent as a
difference: the server refuses to start on it unless you allow it, by name,
for that deploy.

## What the server compares

The relay keeps what each audience declared when it last ran, table by table
(`sync.audiences.tables`): the table's key, its rule — the relation its rows
are read from, its route, what it points at, its groups, the view that
routes it — its columns and their types, the view its columns are read
`from` and the parents it copies, its codec and the codec's version
([`Codec::version`](codecs.md#the-version-of-a-mapping-codecversion)). The
first pass of a new build compares its own declaration with that, table by
table, and what changed decides what is sent.

Every row the server records a replica holding carries a fingerprint of what
it was sent of it ([How it works](../how-it-works.md#fingerprints-of-what-was-sent)).
That is what the server compares a row with, as it would send it now: the
same bytes, nothing to send.

## What each change sends

| The deploy | What travels | What to prefer |
|---|---|---|
| A column added, nullable or empty | Nothing: a null column is not written, so no row's bytes change. | Add it nullable, and fill it after, in batches: the backfill travels as the edits it is. |
| A column added, filled in k rows | Those k rows, to each replica holding them. | — |
| A column added with a default that is not null | Every row of the table: each one's bytes changed. | Nullable, then filled. |
| A column dropped | Nothing. The fingerprints are taken again (a **rebase**); each replica keeps the column until its own migration drops it, which changes nothing it holds of what the server sends. | Drop it from the row and its view first, from the table after. |
| A type that writes values alike — a longer `varchar`, `int4` to `int8` in a message that carries 64 bits | Nothing: every row is encoded again, and no fingerprint differs. | — |
| A type that writes some values otherwise — text made a number, another scale | Only the rows whose value is written otherwise (`007` becomes `7`; `12` stays `12`). | Expand and contract: a new column of the new type, filled, readers moved, the old one dropped — each step cheap. |
| A codec's version raised, its mapping changing k rows | Those k rows. | Raise it whenever a test of a mapping's bytes fails. |
| A rule — `sync`, `active`, the routing view, groups, references, `from` | The rows the rule now sends a replica that it lacks, and the rows it no longer sends it taken back; what stays stays. In a view read `from`, only the rows whose bytes change. | A rule that moves many rows, at a quiet hour. |
| A table new to the audience | That table, whole — every row its rule sends each replica, or, with no rule of its own, every row what a replica holds needs (the followers of its rows, the rows they point at) — and nothing else. | Alone in its deploy, if large. |
| A table no longer held | Nothing. The server lets go of what it kept of it; each replica keeps its rows until its own migration drops the table. | — |
| A table held again, after a deploy let go of it | Refused, unless allowed: its replicas may still hold rows of it the server deleted since, which only a snapshot sweeps. | A table dropped stays dropped; a new one under another name is new. |
| A table's key — its columns, their types, a key column's scale or length | Refused, unless allowed: see below. | Keys of a mirrored table never change. A new key is a new table: declare it, fill it, drop the old one once nothing reads it. |
| The replicas' relation, what makes one live, the partition column | Refused, unless allowed. | A migration with a window. |

Several changes in one deploy send the sum of what each sends alone.

## How a table is sent again: refresh

A table whose rows are written otherwise is **refreshed**. The relay takes
it a batch of keys at a time — [`Settings::refresh_batch`], 5 000 by default
— in the transaction of an ordinary pass, beside the changes the pass plans:
the next keys the audience's replicas hold of the table, each encoded once
as this build encodes it, and compared with what each replica holding it
was sent — a row a replica holds in a version older than the row, that
no change is to send it again, as well. A row that differs goes in the
pass's messages, an ordinary row to
hold — the replica holds it already, and its parents with it — and is
recorded with its new fingerprint; a row that does not is neither sent nor
touched. A live edit waits behind one batch at most.

Where the refresh is (the last key it went past) moves on in the same
transaction as the messages are written: a relay stopped between two
batches goes on where it was, missing nothing and sending nothing twice. A
row an edit is still to send is left to that edit, which sends it as it is
written now; a row a replica refused is sent again whatever it was sent; a
replica to be provisioned is sent everything anyway. A row that cannot be
encoded now cannot go, as any row that cannot go: it is taken back from
whoever holds it and set aside until a fix lets it through.

A table that only dropped columns, with the same codec at the same version,
is **rebased** instead: the same batches, nothing sent, the fingerprints
taken again. A refresh still under way when the next deploy comes begins
again, and stays a refresh whatever that deploy changed: the rows it had
not gone past are still to be sent.

A table whose rule changed is compared rule by rule: what its rules send
each replica of each partition is compared with what it holds — every row
it holds of the table in question, so what it keeps brings the parents and
followers the rule now needs — and the difference is sent and taken back,
in the plan of an ordinary pass. Its refresh, if the deploy also writes its
rows otherwise, waits for that.

The overview counts a refresh as a pending note until it is done, and one
that fails for good — its rows do not load — is parked, holding back
nothing else, and goes on where it was after a deploy.

## What the server refuses

A change of which row is which cannot be sent as a difference: the rows a
replica holds under the old key would never be let go of. The server
refuses to start — `Server::new` and `Server::install` fail with
`Error::Misuse`, naming what changed and what to do — on:

- **a table's key** that changes — its columns, their types, or the table
  it is of — unless the audience is declared with
  `.allow_full_table("table")`;
- **a table held again** that a deploy let go of, unless with
  `.allow_full_table("table")`;
- **the replicas** — their relation, what makes one live, the partition
  column — unless with `.allow_reprovision()`;
- **a database whose engine kept only a digest** of what the audience
  declared (a build before 0.9.0) and a deploy that also changes it: the
  server cannot tell what changed. Deploy 0.9.0 with the declaration it
  last ran with first; or allow it with `.allow_reprovision()`;
- **a change that refreshes or rebases a table while the fingerprints of
  what was sent are not all taken** (`overview.baseline.done`; the rows that
  will never have one do not hold it back): a row without one would be
  taken for one the replica holds otherwise. Run the declaration the engine
  last ran with until they are.

Allowed, the change provisions every replica of the audience again, from
scratch: a snapshot sweeps what it does not name, and only a snapshot does.
A snapshot of one table would have to begin the replica's chain anew, which
a replica restored from an older copy would take for its own — so there is
none. Remove the call once the deploy ran: it allows the same change in
every later one.

## Replicas of another build

A replica reads a row as its own build maps it. One of an earlier build
ignores a field it does not know — a column added, a field the new mapping
fills — and would hold less than the server records sending it. So each
replica says, with what it applied, the version of each table's mapping it
reads by ([the protocol, 5.2](../protocol.md#52-to-the-server-what-was-applied)):
a `magic_sync` replica says what its codecs declare, the same list as the
server's. A replica that says nothing is of the empty version.

- A refresh goes only to the replicas of the version the server declares.
  One of another is sent nothing of it: what would arrive different is
  marked (`sync.held.lagged`), and it keeps the fingerprints of what it was
  sent.
- A change sent meanwhile to a replica of another version goes as ever, and
  is marked too: the replica may have read it otherwise.
- Once the replica says it maps the table at the version declared — its
  build updated — and holds rows marked, that table is refreshed for it
  alone: the rows marked, and any whose bytes differ from what it was sent.
- What a replica is sent before it says any version — a new replica's
  snapshot, sent before its first acknowledgement — was sent at the version
  the server declared then. Read at the first version the replica says, or
  at the one the server declares when it looks, it needs nothing: a new
  replica of the current build is not sent its snapshot again, and a row
  whose bytes differ since goes as any. Read at another, all of it is
  marked, and goes again once the replica catches up.
- A replica that never says versions — an earlier build, or one of your
  own that does not send them yet — is of the empty version: it is sent no
  refresh of a table whose version you declare, and its status lists the
  table ([Progress](progress.md#a-replica-of-another-version)).

So the order of a deploy does not matter for what each replica ends up
holding: update the replicas first, and the server's refresh finds them of
its version; update the server first, and each replica is sent the
difference as it catches up.

## Two builds at once

A deploy that runs the old build and the new side by side, for a while,
must not let them take turns running the relay: each would find the other's
declaration and refresh what the other just wrote. Give each build your
schema's version — the number of your last migration, say —
in [`Settings::schema_version`]: a relay of a lower version than the one
that last ran stands by, and leaves the lock to the later build. Going back
to an earlier build on purpose is [`Settings::allow_rollback`]: it runs the
relay, and sends what its declaration makes arrive different, as any
deploy.

## Mappings and their bytes

The server sees a column added and a codec of another message; it cannot
see a mapping that writes a row otherwise with the same message and the
same columns. Keep the bytes of a fixed set of rows per table in a file
beside your tests, and a test that fails when they change: raise the
codec's version when it does, and the rows the new mapping changes travel.
A mapping changed with its version left as it was is never seen, and the
replicas keep what the earlier one wrote.

A row is the same bytes every time it is encoded: `Codec::json` writes its
columns in the order of their names and leaves a null one out, and a
protobuf message leaves out a field at its default and writes the rest in
the order of their tags. A `map` field breaks that — its entries are
written in no fixed order — so no message of an audience has one.

## The batch: measured

A refresh's batch is keys of the table; each key costs one encoding, and a
comparison per replica holding it. Measured on a table of 60 000 rows held
by two replicas each — the widest row an ERP holds, a customer with its
address and tax data, about 650 bytes as JSON, and a narrow one, about 100 —
with a live edit every few milliseconds beside the refresh, in a release
build, PostgreSQL 18 on the same machine
(`cargo test --release -p magic_sync --features postgres bench_refresh_batch -- --ignored --nocapture`):

| Table | Rows changed | Batch | Pass p50 / most | Live edit wait p50 / **p95** (second run's p95) / most | Locks held, most | Keys a second |
|---|---|---|---|---|---|---|
| wide | all | 1 000 | .14 / .33 s | .23 / **.39** (.34) / .51 s | .33 s | 6 500 |
| wide | all | 2 000 | .39 / 1.12 s | .69 / **1.34** (.41) / 1.56 s | 1.11 s | 4 100 |
| wide | all | **5 000** | .42 / .48 s | .59 / **.84** (.84) / .96 s | .47 s | 11 400 |
| wide | all | 10 000 | .80 / .84 s | 1.08 / **1.55** (1.69) / 1.61 s | .82 s | 12 400 |
| wide | all | 20 000 | 1.51 / 1.52 s | 1.85 / **2.92** (3.01) / 3.02 s | 1.50 s | 12 900 |
| wide | none | 1 000 | .08 / .14 s | .13 / **.22** (.25) / .26 s | .14 s | 12 000 |
| wide | none | 2 000 | .05 / .14 s | .08 / **.15** (.26) / .22 s | .14 s | 33 600 |
| wide | none | **5 000** | .09 / .10 s | .16 / **.19** (.34) / .19 s | .10 s | 50 400 |
| wide | none | 10 000 | .17 / .19 s | .29 / **.34** (.46) / .36 s | .19 s | 56 000 |
| wide | none | 20 000 | .30 / .31 s | .50 / **.59** (.71) / .60 s | .31 s | 62 100 |
| narrow | all | 1 000 | .06 / .09 s | .10 / **.14** (.22) / .18 s | .09 s | 14 700 |
| narrow | all | 2 000 | .12 / .22 s | .18 / **.25** (.32) / .37 s | .22 s | 16 100 |
| narrow | all | **5 000** | .28 / .32 s | .41 / **.55** (.63) / .60 s | .32 s | 17 300 |
| narrow | all | 10 000 | .57 / .68 s | .85 / **1.20** (1.17) / 1.28 s | .68 s | 16 200 |
| narrow | all | 20 000 | 1.23 / 1.25 s | 1.53 / **2.34** (2.16) / 2.48 s | 1.24 s | 16 400 |
| narrow | none | 1 000 | .03 / .05 s | .04 / **.07** (.15) / .08 s | .05 s | 30 600 |
| narrow | none | 2 000 | .03 / .06 s | .05 / **.09** (.06) / .12 s | .06 s | 50 500 |
| narrow | none | **5 000** | .07 / .12 s | .11 / **.19** (.12) / .22 s | .11 s | 62 400 |
| narrow | none | 10 000 | .09 / .18 s | .17 / **.28** (.27) / .30 s | .18 s | 81 600 |
| narrow | none | 20 000 | .28 / .35 s | .41 / **.59** (.54) / .63 s | .34 s | 66 300 |

One pass of the first run at 2 000 on the wide table was slow (1.1 s), and
its p95 with it; the second run's was 0.41 s. The largest message was
368 540 bytes on the wide table and 80 599 on the
narrow one, within the half megabyte a message may hold by default whatever
the batch: the relay fills messages by its own bounds, not by the batch. The
relay's peak resident memory stayed between 33 and 98 MiB (rising to 98 MiB
at 20 000 on the wide table); what a batch adds is its rows encoded once,
about 3 MiB at 5 000 wide rows, beside the relay's bounded buffers.

**5 000 keys stays the default:** it is the largest size whose p95 wait of
a live edit is a second or less on both tables, every row changed — the
worst case — and no message exceeds the transport's limit. 10 000 already
waits 1.2 to 1.7 s. The two tables differ by a factor of about one and a
half at each size, not enough to make the batch adapt to the time a pass
takes; a table much wider, or held by many more replicas per key — each
adds a comparison and, when it differs, a row to send — is where a smaller
`refresh_batch` pays.

[`Settings::refresh_batch`]: server.md
[`Settings::schema_version`]: server.md
[`Settings::allow_rollback`]: server.md
