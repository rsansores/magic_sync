# Provisioning a replica

A new replica holds nothing. **Provisioning** sends it everything it should
hold, then tells it to let go of anything else it has.

> **You write** nothing for a new replica: before every pass the relay looks
> at the replicas, and provisions each one it sees live for the first time —
> or live again, or in another partition than before. One that stops being
> live, or whose row is gone, is forgotten and sent nothing until it is live
> again. The shop's head office only writes the register's row when it
> introduces itself.

To provision one again on demand, in any transaction of yours:

```rust,ignore
{{#include ../../snippets/src/server.rs:resync}}
```

The last argument of `note_resync` is the replica's partition, when you use
partitions. A "send it everything again" button for an operator is that
function.

> **What happens:** the next pass forgets what the server thought the replica
> held, and sends everything its rules say it should hold, numbered as one
> *snapshot*, followed by an end marker. On the end marker, the replica deletes
> (or retires) every row of those tables the snapshot did not name. A newer
> snapshot supersedes one still in progress, and what the replica was owed
> before it is dropped: the snapshot carries it.
>
> You rarely need it to repair anything. The server provisions a replica
> again by itself when what it holds may be wrong: when it says it missed a
> message (each names the one before it), or applied one this server never
> numbered — its database restored from an older copy, which provisions
> every replica again; when, every hour, the fingerprint it
> reports of what it holds does not match what the server recorded; and when
> it leaves the last messages it was sent unconfirmed for long
> (`Settings::unconfirmed_after`) while nothing newer goes to it — the
> transport may have lost them.

## Holding, suspending and forgetting a replica

Besides your word on whether a replica is live, the engine keeps where each
one is in its life ([`lifecycle`](../api.md)), and you change it in any
transaction of yours, by these and nothing else:

```rust,ignore
{{#include ../../snippets/src/server.rs:lifecycle}}
```

| State | Sent to | Its uploads | Kept for it |
|---|---|---|---|
| `pending` | no | — | the changes of its partition after its mark |
| `provisioning` | a snapshot, until it confirms it | filed | what it holds |
| `running` | every change | filed | what it holds |
| `suspended` | no | filed, as ever | what it holds, and the changes of its partition after its mark, or not sent it by then |
| `forgotten` | no | as any replica's that holds nothing | nothing |

- **`engine().suspend(&mut tx, scope)`** stops sending to every replica of
  the scope at a mark taken then: nothing more is planned for it, while
  what it uploads — sales, the state of its equipment — is filed as ever.
  What it holds stays recorded, and every change of its partition after the
  mark, or not sent it by then, is kept for it, done or not, past
  `Settings::prune_after`.
  **`resume`** provisions it again, by adoption, and sends to it from then
  on; how sending to it went before is forgotten, so a send that failed
  before it was suspended does not report it unreachable.
- **`engine().mark(&mut tx)`** takes a mark, and **`hold(&mut tx, replica,
  partition, mark)`** says a replica not live yet already has its partition
  as of it — written by a bulk load, say: it is sent nothing, and the
  changes of its partition after the mark are kept for it until you make it
  live, which provisions it by adoption. Moved to another partition, or its row
  deleted, before then, it is forgotten: the mark says nothing of where it
  is now. Hold it within `Settings::prune_after` of the mark: `hold`
  refuses a mark taken longer ago, and one a prune went past — a change
  after it already pruned — whenever it was taken; take a new one.
- **`forget`** lets go of a replica — pending, sent to or suspended: what
  the engine records it holding, what waits in its outbox, every change kept
  for it, how sending to it went. It is sent nothing until you make it live again or, while you still
  count it live, `resume` it; either provisions it from scratch.

Each takes a `Scope`, as the status reads do — some replicas, a partition,
an audience, or all of them — and answers the replicas it changed. Call `suspend`,
`resume` and `forget` in a short `READ COMMITTED` transaction (the default),
or outside one: each waits for a pass under way to commit, and the next pass
waits for it, so no pass plans from an earlier snapshot for a replica it let
go of. `hold` waits for no pass, in any transaction: no pass plans for a
replica not live. It waits for a prune under way, and a prune does not wait
for it: until your transaction ends, the prunes delete no change. A replica
you stop counting live is forgotten, suspended or not; one you make live is
provisioned, whatever it was, and so is one live you move to another
partition — a suspended one too.

> **What happens:** a mark is a snapshot of the server's transactions, never
> a time. A change counts as after the mark when the transaction that made
> it is one the mark's snapshot does not see committed: one still running
> when the mark was taken is after it, even if it began before and its
> change was numbered before. The clock cannot say that — a change is
> stamped when its transaction began, not when it committed — nor can the
> numbers of the changes.
>
> What the prunes deleted is judged the same way: each records how far it
> went — the highest number and transaction of a change it deleted — and a
> hold refuses a mark a change pruned may be after. A mark taken before the
> last prune that deleted anything committed lost nothing to it; one taken
> in a cluster the database has left since is refused.
>
> Nothing here has a time limit or a cap, as a PostgreSQL replication slot
> has none: the engine never forgets a replica by itself, and a replica
> suspended for a month keeps a month of changes. What each one waiting
> retains is a status read away ([Progress and health](progress.md#what-a-replica-waiting-keeps)),
> and past `Settings::retention_alarm` bytes it is an alarm — for you to
> resume it or forget it.

## Provisioning by adoption

A replica resumed, or held and made live, is **adopted** from its mark: it
has what it should hold as of the mark already, so the snapshot sends whole
only what changed since, and names every other row by its key and its
**identity** — a few bytes instead of the row. The rest of the snapshot is
as any: its end lets go of what it did not name, and a row it kept is
named. A table goes whole unless its codec says what a replica knows each
row by:

```rust,ignore
{{#include ../../snippets/src/server.rs:identity}}
```

- `Identity::Key` — the key alone: a replica that keeps rows under their
  keys, as the engine's own does, needs nothing else.
- `Identity::Columns(bytes)` — the key and what a replica that keeps rows
  under names of its own knows the row by — an ERP that applies through its
  own services and knows a customer by its code — encoded as you like: the
  replica reads them, the engine does not.
- `Identity::Whole` — this row goes whole: one the replica cannot know by
  an identity — one an ERP rebuilds from more than one column, say.

Per row: a table can keep most rows and send some whole.

> **What happens:** a row goes whole when it changed after the mark —
> committed after it, or in a transaction in flight when it was taken — or
> a parent whose columns it copies did; when, of a replica held at the
> mark, what brings its table's rows to replicas changed since — its groups,
> the view routing it, the rows pointing at it or that it follows — and the
> whole table goes so; when, of a replica suspended there,
> a change of it was not sent before the suspension, or the engine does not
> record it holding the row as it encodes it now, or not as a mapping it
> reads now; when the table was written otherwise since (a refresh noted
> after the mark), to a replica held there, or to one suspended of a row it
> has no fingerprint of; and when a [bulk
> load](bulk.md) the replica is not held by, finished or settled after the
> mark, wrote its table — every row of the load's partition goes whole, and
> of a replica held at the mark every row of a table whose reach that table
> is part of, as the load noted none of it. Every other row is kept.
> The engine records the replica holding each, as if it had just sent it.
>
> A replica that does not hold a row kept — lost since, or a row that came
> into its reach through another row's change, a group or a route —
> rejects it, not held, and the retry of what it refused sends it whole:
> nothing is lost, it only arrives later. The engine's own replica keeps a
> row it holds live, and rejects any other; a replica that applies through
> another system's services adopts it into its ledger by its identity
> instead ([the protocol, Appendix B](../protocol.md#appendix-b-a-replica-that-applies-through-another-systems-services)).
>
> Adoption reads `kept` rows, of protocol 2: a replica whose last upload
> spoke an earlier one is provisioned from scratch, and so is one a
> provisioning was noted for while it waited — its digests disagreed, it
> missed a message, an operator asked: a provisioning noted for a replica
> suspended is no longer lost, it is the one it resumes with.
