# A replica

A replica's side is one value too, a [`Replica`]: you hand it every message
that arrives, and run its upward loop in a task of its own.

## Building it

> **You write** (`examples/shop/register/src/main.rs`):

```rust,ignore
{{#include ../../../examples/shop/register/src/main.rs:build}}
```

`me` says which replica this is: a `Uuid` the server knows (a row of
`shop.registers`). When a replica does not know its id until it is set up,
implement [`Identity`] instead, answering `None` until it does: nothing goes
up until then.

> **What happens:** until the replica first runs knowing its id — built
> with it, or sending or applying a message once `Identity` answers — its
> database refuses none of your writes: you are setting it up. A
> placeholder of its own row, say, renamed once it learns its id, with the
> rows of its own that point at it. What you wrote to the server's tables
> is not noted, and the provisioning sets it straight: the rows the server
> sends overwrite the ones of the same key, and the ones it does not send
> go. What you wrote to the replica's own tables is noted by the key it has
> by then, and goes up once the replica knows which it is. From then on,
> the server's tables are the server's.

`run` sends up until the future it is given resolves, finishing what it is
sending.

`Replica::new` refuses a connection the engine cannot keep its word on, and
so does every message it applies, on whichever connection of the pool:
commits that are not durable (`synchronous` below `FULL`, which sqlx's pools
keep by default), since a message the replica acknowledged must still be
applied after a power cut; a journal that cannot roll back (`journal_mode`
`OFF` or `MEMORY`, of a database with a file; one in memory has no crash to
survive), since a message is applied whole or not at all; and
triggers that miss the rows a conflict replaces (`recursive_triggers`, off
by default), since a row an `INSERT OR REPLACE` deletes must go up as gone.
Set them in the pool's options, so every connection has them:

```rust,ignore
{{#include ../../../examples/shop/register/src/main.rs:pool}}
```

## Taking what the server sends

> **You write** a loop over your transport: hand each message to `receive`,
> and acknowledge it to the transport **only after `receive` returned `Ok`**.
> The shop's asks the head office for the next message, which answers as
> soon as there is one, and acknowledges it by its id:

```rust,ignore
{{#include ../../../examples/shop/register/src/main.rs:receive}}
```

> **What happens:** the message is applied in one transaction, and committed
> before `receive` returns. A message at or below the last one applied is a
> redelivery and changes nothing. A row this replica cannot take — it does not
> decode, a constraint refuses it — is left out and reported, and the rest
> applies: one bad row never blocks the queue. An error means the replica's own
> storage failed, or the message speaks a later protocol than this build:
> don't acknowledge, and it comes again.

`receive` answers what it did — `Received::Applied` with the keys of every
row it applied, per table — so you can react: the shop's loop logs it; a
screen would refresh when products arrived.

## Sending things up: the uplink

> **You write** one method: send these bytes to the server. It is a
> transport too, and provides [the same](../protocol.md#2-what-the-transport-must-provide);
> the shop's is a POST to the head office, which answers once it filed what
> came:

```rust,ignore
{{#include ../../../examples/shop/register/src/main.rs:uplink}}
```

> **What happens** in `run`: whenever there is something to say — a receipt
> written, a message applied, an hourly fingerprint due — it gathers it into
> one message and sends it through your uplink: the rows written since, as
> they are *now* (a receipt edited twice goes up once), the rows it could not
> take, the last message it applied, and its fingerprints. Once the uplink took
> it, that is recorded; a receipt is forgotten only when the server says it
> filed it, and sent again if the server never answers — unless your uplink
> says it still holds the copy: one that stores and forwards (a local queue)
> returns a receipt from `send` and answers `holds`, so a register offline for
> a month leaves one copy of each row in it, not one every ten minutes. The
> shop's POST is answered once filed, so it returns no receipt. When the uplink fails
> for a while, it backs off and tries again; nothing is lost. When it refuses a
> message for good, the rows it carried are set aside, counted in the backlog,
> until the replica runs again with a build that may send them.

After writing something you want to see go up at once, call
`replica.nudge()`; otherwise it goes on the loop's next turn.

### Lanes

A replica that writes a table often — positions, readings — can give it a lane
of its own, so it never waits behind the rest, nor the rest behind it:

```rust,ignore
{{#include ../../snippets/src/replica.rs:lanes}}
```

Your uplink gets the lane's name and sends each on its own stream, each kept
in order. Each lane runs on its own: one whose uplink fails waits out its own
backoff, and one whose send hangs is given up on after `send_timeout` (30
seconds unless you set it), while the others go on.

## Keeping its history bounded

A replica's own history — records it writes, which go up and never come
down — grows for as long as it writes. Nothing deletes a row of it the server
has not filed: the database refuses (`… is history: a row the server has not
filed yet is not deleted`), and a row it filed may go, leaving nothing to send.
To keep a table bounded, declare how much of it the replica keeps, and the
engine forgets the rest:

```rust,ignore
{{#include ../../snippets/src/replica.rs:evict}}
```

> **What happens**: as `run` starts, every `evict_every` (15 minutes unless
> you set it), when you call `replica.evict_now()`, and when you say storage
> changed (`replica.set_pressure(Pressure::Critical)`), each table is swept:
> rows the server filed older than `max_age`, then, while it holds more than
> `max_rows`, the oldest rows it filed and — for a table whose `room` lets it
> lose rows — the oldest it has not. Oldest is the order they were inserted
> in, whatever the replica's clock said. A forgotten row is not a delete:
> nothing goes up for it, its note goes with it, and so do the records
> pointing at it whose own policy would take them. Each row the server had not filed
> is counted, in the same transaction, and offered to your `OnLost` until it
> takes it; `replica::status` shows what each table forgot, and how far over
> its cap one is whose `keep` or `room` keeps the rest.

`Room::Filed` is for business data: a row goes only `min_filed_age` after
the server filed it, so a server restored from a backup older than that has
not lost the only other copy. `Room::Any` is for telemetry, which may be
lost; `Room::AnyWhenCritical` keeps what the server has not filed until you
say storage is critical — your host, which knows what else fills the disk,
says so. A `keep` condition keeps rows a read of yours takes for what stands
now (the sales of a cut still open). Only a record not keyed by its replica
can be declared: one the server sends, or compares with yours, would come
back; one keyed by its replica sends its deletes.

A sweep forgets rows in transactions of up to 2 000 rows, chosen outside the
write lock, and lets the lock go between them for as long as it held it: a
write of yours waits one transaction at most — in WAL mode, which a replica
that sweeps should use: in another journal mode the reads choosing the rows
hold writers back too. SQLite reuses the pages it frees; the file does not
shrink, and does not grow past where it stood. A record pointing at a row
goes with it only as its own policy would take it.

[`Replica`]: ../api/replica/magic_sync/run/replica/struct.Replica.html
[`Identity`]: ../api/replica/magic_sync/run/replica/trait.Identity.html
