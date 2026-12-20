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
  load's mark, however long ago the load began — the changes of its
  partition after the mark are kept while the load is open: sent nothing,
  and every change of its partition after the mark is kept for it until you
  make it live.
- **`load.enlist(&mut tx)`**, in each transaction of the load — `READ
  COMMITTED`, in any process: of every table with the partition column —
  broadcast, routed, assigned, following another, or held only as what
  points at it — its inserts of a row in the load's partition, and its
  updates of a row there before and after that keep the row's key and what
  it points at, are not noted; nor are its inserts there into a group's
  tables. Everything else is noted as ever: a delete, an update that
  changes a row's key or what it points at, a row that moves into or out of
  the partition, a row of a table without the partition column or whose
  columns another table copies (`from`), what a routing view reads — a
  note a statement, not a row — a group table's update, and everything a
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
> shared; the trigger of a table with the partition column
> (`sync.note_partitioned_row`, or `sync.note_partitioned_group` for a
> group's) takes it too, skips the row, and records once a transaction that
> the load wrote the table (`sync.bulk_tables`). A finish takes the lock
> alone, so it waits for every transaction that wrote unnoted, and one
> after it is not enlisted. A `sync.bulk` that names a load unknown or
> finished, or another transaction — set by hand, or left on the session —
> or one in a transaction that is not `READ COMMITTED`, enlists in nothing:
> every write is noted, and PostgreSQL warns once a transaction.
>
> The first pass of the relay that sees the load finished provisions again
> every replica of the partition it sends to — they have none of what the
> load wrote, which has no notes. A replica of another partition is sent
> only the difference, for the tables the load wrote: one that holds a row
> of the partition has those rows encoded again and is sent the ones that
> differ from what it was sent; one a row of the load's may be given to —
> assigned to it, in a group given to it, following a row it holds — or
> that holds such a row, has what its rules give it of that table compared
> with what it holds, and is sent what it lacks and the rows it no longer
> should hold are taken back, with what they point at and what follows
> them, as after a deploy that changes a rule ([Changing the schema without
> resending](schema-changes.md)). Each is a note of its own, for that
> replica and table, planned beside the changes that keep coming; the rows
> encoded again go a batch at a time (`Settings::refresh_batch`), and a
> relay stopped in the middle goes on where it was. Nothing else of the
> other partitions is read or sent. A replica made live while the load goes
> on is provisioned when it arrives, and again then. One held stays held,
> and is provisioned when you make it live; one suspended, when you resume
> it — both [by adoption](provisioning.md#provisioning-by-adoption) from
> their mark. One the load is held by keeps what the load wrote; one it is
> not held by, of any partition, whose mark the load was not both finished
> and settled by, is sent whole every row of the load's partition of a
> table the load wrote, and, held at its mark, every row of a table those
> bring in reach: the load noted none of them. A running replica that
> holds the load is provisioned from scratch, as one that lacks it. A load
> settled is kept until no replica waits at a mark it is not settled by.
> While a load is open, every change of its
> partition after its mark is kept past the prune, for a replica you say
> holds it later; one held already at an earlier mark keeps that one.
>
> The roles: every role that writes a mirrored table needs `SELECT` on
> `sync.bulk_loads`, which the triggers read, and `INSERT` on
> `sync.bulk_tables`, which they write; the one that runs loads `SELECT`,
> `INSERT` and `UPDATE` on `sync.bulk_loads`, `USAGE` on its sequence,
> `INSERT` on `sync.bulk_holders`, and what a mark and a hold need.

## Changes nobody is owed

Before it plans a batch, the relay marks done, without planning them, the
changes of rows of a partition it sends to no replica in — none provisioning
or running, in any audience — that no replica holds, has to take back or has
set aside: planning them would send nothing. Only a table whose rows go to
no replica of another partition but one that holds them qualifies —
broadcast, routed (a view pairs a row with replicas of its own partition) or
held only as what points at it, in every audience that holds it; copied
from by none, read by no view that routes a table. A row assigned, in a
group, or that follows another may go to a replica of another partition that
holds none of it yet, and is always planned. A replica of that partition
that comes later is provisioned, and one held or suspended there keeps them,
done or not, as it keeps every change after its mark. A change of no
partition, and a provisioning, are always planned.
