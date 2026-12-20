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
  **`resume`** provisions it again, and sends to it from then on; how
  sending to it went before is forgotten, so a send that failed before it
  was suspended does not report it unreachable.
- **`engine().mark(&mut tx)`** takes a mark, and **`hold(&mut tx, replica,
  partition, mark)`** says a replica not live yet already has its partition
  as of it — written by a bulk load, say: it is sent nothing, and the
  changes of its partition after the mark are kept for it until you make it
  live, which provisions it. Moved to another partition, or its row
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
>
> For now a replica resumed, or held and made live, is provisioned from
> scratch. A later release sends it, of what did not change since its mark,
> only what names each row, and the rest whole: what the marks are kept for.
