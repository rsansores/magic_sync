# Bulk loads

Some writes are wholesale: a company's catalog imported from the old system,
a seed of millions of rows before its first register is set up. Noted row by
row, each would be a change for the relay to plan, and kept for every
replica waiting in the partition — however many of them only repeat what a
replica already has, or will be sent whole anyway.

A **bulk load** writes one partition without a note per row:

```rust,ignore
{{#include ../../snippets/src/server.rs:bulk}}
```

- **`bulk::begin(&mut tx, partition, why)`** opens a load of one partition,
  at a mark taken then ([Holding, suspending and forgetting a
  replica](provisioning.md#holding-suspending-and-forgetting-a-replica)).
  There is no time limit: a load stays open until you finish it.
- **`load.held_by(engine, &mut tx, replica)`** says a replica of that
  partition has what the load writes, besides what the engine sends it — a
  register seeded from the same source, say. One not live yet is held at the
  load's mark: sent nothing, and every change of its partition after the
  mark is kept for it until you make it live.
- **`load.enlist(&mut tx)`**, in each transaction of the load — `READ
  COMMITTED`, in any process: its inserts and updates of a row in the
  load's partition — before and after the write — are not noted, for a
  table bound to its partition: one broadcast in every audience that holds
  it, copied from by none and read by no view that routes a table, whose
  rows go to the replicas of their partition alone, and to one that holds a
  row pointing at them. Everything else is noted as ever: a delete, an update that changes a row's
  key, a row
  of another table — one that follows another, or that a replica, a group
  or a view places, may go to a replica of another partition — a row that
  moves into or out of the partition, a group's members, and everything a
  transaction not enlisted writes: an edit a user makes while the load goes
  on travels as any other.
- **`bulk::finish(&mut tx, load)`** closes it, once every transaction
  enlisted in it ended — it waits for one under way. Finishing it again is
  harmless; a load is never closed by the engine.
- **`bulk::loads(&mut conn, partition)`** lists the loads open, and those
  finished that the relay has not settled yet, with who holds each: what an
  operator's panel shows.

> **What happens:** enlisting sets `sync.bulk` for the transaction, naming
> the load and the transaction itself, and takes the load's advisory lock
> shared; the trigger of a table bound to its partition
> (`sync.note_bound_row`) takes it too, and skips the row. A finish takes it
> alone, so it waits for every transaction that wrote unnoted, and one after
> it is not enlisted. A `sync.bulk` that names a load unknown or finished,
> or another transaction — set by hand, or left on the session — or one in
> a transaction that is not `READ COMMITTED`, enlists in nothing: every
> write is noted, and PostgreSQL warns once a transaction.
>
> The first pass of the relay that sees the load finished provisions again
> every replica of the partition it sends to — they have none of what the
> load wrote, which has no notes — and every replica of another partition
> that holds a row of a partitioned table now in the load's partition —
> bound or not, as a deploy may have changed that while the load was open. A replica made live while the load goes on is
> provisioned when it arrives, and again then. One held stays held, and is
> provisioned when you make it live; one suspended, when you resume it. For
> now a replica that holds the load is provisioned from scratch as well; a
> later release sends it, of what did not change since the load's mark,
> only what names each row. While a load is open, every change of its
> partition after its mark is kept past the prune, for a replica you say
> holds it later; one held already at an earlier mark keeps that one.
>
> The roles: every role that writes a mirrored table needs `SELECT` on
> `sync.bulk_loads`, which the triggers read; the one that runs loads
> `SELECT`, `INSERT` and `UPDATE` on it, `USAGE` on its sequence, `INSERT`
> on `sync.bulk_holders`, and what a mark and a hold need.

## Changes nobody is owed

Before it plans a batch, the relay marks done, without planning them, the
changes of rows of a partition it sends to no replica in — none provisioning
or running, in any audience — that no replica holds, has to take back or has
set aside: planning them would send nothing. Only a table whose rows go to
the replicas of their own partition alone qualifies — broadcast in every
audience that holds it, copied from by none, read by no view that routes a
table: a row that follows another, or goes where a group or a view says,
may go to a replica of another partition. A replica of that partition that
comes later is provisioned, and one held or suspended there keeps them, done
or not, as it keeps every change after its mark. A change of no partition,
and a provisioning, are always planned.
