# The server

The server's side is one value, a [`Server`], that you build once and run in a
task of its own. It needs three things from you: its audiences — where each
kind of replica is, and the tables it holds with their codecs — how bytes
reach a replica, and what you know about a replica that sends something up.
The shop serves one kind of replica, its registers; a server of several is
[Several kinds of replica](audiences.md).

## Where the replicas are

> **You write** (`examples/shop/rows/src/lib.rs`):

```rust,ignore
{{#include ../../../examples/shop/rows/src/lib.rs:registers}}
```

`shop.registers` is a table or a view with an `id` column; `registers` is its
name as foreign keys name it; `active` is the condition a register that
should receive anything meets. A register that becomes active is provisioned
([Provisioning](provisioning.md)); one that stops being active is forgotten.

They are the shop's one **audience**: `Audience::new("registers", REGISTERS,
codecs())` — a name, where the replicas are, and the tables they hold.

`Replicas::partitioned_by("company_id")` names a column that splits rows and
replicas into groups no row crosses — one per customer of a multi-customer
system, say: a `broadcast` row reaches every live replica *of its partition*
([Recipes](recipes.md#several-companies-on-one-server)). The shop has one
company, so none.

## How bytes reach a replica: the transport

The engine hands you each message as bytes, for one replica, and you deliver
it. How is yours — a broker, HTTP, a queue of your own — but a transport must
provide what [the replica protocol requires of it](../protocol.md#2-what-the-transport-must-provide):
nothing it took is lost, a replica's messages arrive in order and one at a
time, a message comes again until it is acknowledged, and an acknowledgement
names its message. The engine's guarantees rest on it.

> **You write** one method: send these bytes to that replica — of that
> audience, should the server serve several. The shop's transport is a queue
> per register in the head office's own database, which a register reads
> over HTTP (`examples/shop/server/src/main.rs`):

```rust,ignore
{{#include ../../../examples/shop/server/src/main.rs:transport}}
```

`id` names the message: the shop gives it to the register with the message,
and the register acknowledges it by that name, which takes that message —
and no other — out of the queue:

```rust,ignore
{{#include ../../../examples/shop/server/src/main.rs:next}}
```

With NATS JetStream, the stream is the queue, and a durable pull consumer per
replica with `max_ack_pending = 1` hands out one message at a time.

When sending fails, say whether a retry may help:

```rust,ignore
{{#include ../../snippets/src/server.rs:transport_errors}}
```

> **What happens:** either way, that replica waits out a backoff while every
> other replica carries on; the message stays first in its outbox, with
> everything after it, and goes again, in order, when the backoff ends. A
> refusal shows in its `last_error`; a message refused for good again and
> again, or an outbox grown past its bound, is dropped and the replica
> provisioned again — an alarm. The same message always goes under the same
> `id`. A send that does not answer
> within `send_timeout` is a transient failure. The engine never hands a
> transport a message larger than its limit: a row too big for any message is
> set aside instead.

## Building and running it

> **You write:**

```rust,ignore
{{#include ../../../examples/shop/server/src/main.rs:build}}
```

`Server::install` sets up what the database lacks ([The tables](tables.md));
with migrations of your own, use `Server::new` with the same arguments, which
refuses to start on a database that is not set up. `run` returns as soon as
the future it is given resolves — the shop's, on Ctrl-C. A pass it cuts short
is planned and sent again by the next relay, as after a crash:

```rust,ignore
{{#include ../../../examples/shop/server/src/main.rs:shutdown}}
```

> **What happens** in `run`, for as long as your process lives:
>
> - It takes a PostgreSQL advisory lock. Run as many server processes as you
>   like: one of them runs the relay, the others stand by and take over if it
>   goes away. The lock is a session's, so the pool you hand it reaches
>   PostgreSQL directly or through a pooler in session mode: through one in
>   transaction mode (PgBouncer's default) a pass would run on a server
>   process that does not hold the lock, and the relay refuses to.
> - While it holds the lock, it reads the noted changes, plans what each
>   replica should hold against what it holds, and — in one transaction on the
>   lock's own connection, so a process that lost the lock cannot record over
>   the one that took it — records what each replica will hold and writes the
>   messages that carry the difference to the replica's outbox. Then it sends
>   every outbox through your transport.
> - When it takes the lock — usually after a deploy — and every hour, it tries
>   again whatever it set aside: notes it could not plan, rows it could not
>   send, uploads it could not file. A deploy that fixed the cause lets them
>   through.
> - Every few minutes it logs what needs someone: a backlog that is not
>   draining, rows in quarantine. Each of those means *wait* (the network) or
>   *deploy a fix* (a bug), never *go fix the data*.

`Settings` holds the knobs: message size limits, notes per pass, how often it
retries and prunes, how long a send may take and how long
a replica it failed to waits, how long a replica may leave what it was sent
unconfirmed before it is provisioned again, and `role` — a role every
transaction of the engine's own assumes, when your connecting role has less
than it needs. Besides the `sync` schema, the engine needs to create
temporary tables (the database's `TEMPORARY` privilege, which every role
has unless revoked): the relay works out each pass's plan in them, so a
large one is never in its memory whole. `Server::new` refuses to start
without it. Change what you need of the defaults:

```rust,ignore
{{#include ../../snippets/src/server.rs:settings}}
```

## Sending in turns

A pass writes what every replica is owed at once, and by default sends it at
once too. When a large table is given to many replicas, whatever holds their
messages until they take them — a broker's stream, say — holds a copy for each.
`Settings::turns` bounds it:

```rust,ignore
{{#include ../../snippets/src/server.rs:turns}}
```

> **What happens:** a replica owed more than `small` bytes waits for its turn,
> those that waited longest first. While it is its turn, it is sent no more
> than `unconfirmed_bytes` ahead of what it confirms; its turn is over once
> it confirms everything it was owed when the turn came. One that leaves what
> it was sent unconfirmed for `lapse_after`, or that a send fails to, loses its
> turn to the next and waits for another, so a replica that is away holds up
> no other.

What was sent to a replica that went away stays with the transport, up to
`unconfirmed_bytes` for each such replica. When it is provisioned again — for
its silence, or because its outbox outgrew its bound — it is sent as many
anew, and what it was sent before stays there too, until the transport drops
it. A replica in the middle of its turn is sent more on the relay's next
pass after it confirms, so `unconfirmed_bytes` over the time a pass and a
confirmation take is as fast as one is sent to. The server refuses to start
with `unconfirmed_bytes` under what one message may take, or not under
`outbox_bytes`.

A replica that waits keeps its messages in its outbox, and what changes
meanwhile joins them, as it does while it is sent them. Past `outbox_messages`
or `outbox_bytes` they are dropped and the replica is provisioned again, with
an alarm that says why they piled up: it waited its turn, it was being sent to,
it stopped confirming, or it could not be reached. It keeps its place among
those that wait; one whose turn it was goes behind those that waited when the
turn came. A snapshot is the most it can be sent, so size both bounds for what
changes in the time the last replica of the fleet waits and is sent to, with
room to spare, or give more turns at once.

`Engine::counts` tells a replica that waits its turn from one being sent its
rows ([Progress and health](progress.md#one-table-over-the-whole-fleet)).

## What replicas send up

> **You write** a route that hands every message from a replica to the server,
> saying which replica it came from — from your transport, never from the
> message itself:

```rust,ignore
{{#include ../../../examples/shop/server/src/main.rs:up}}
```

An error means the message must come again (the database is away, or it
speaks a later protocol than this build); filing it again is harmless. Any
other failure is no reason to send it again: its rows are kept, it is
answered, and they are filed again after a deploy. The shop answers an error
with the status that says whether to try again, which its registers read the
same way:

```rust,ignore
{{#include ../../../examples/shop/server/src/main.rs:failure}}
```

> **What happens:** the rows are filed in a transaction, each by its codec's
> rules — a record kept from its first delivery, the replica's columns of a
> `both` table taken, a catalog refused — under the replica the message came
> from. After the commit, the replica is told its upload was filed, through
> your transport. A row the server cannot file is kept as it came, and filed
> again after a deploy. The same message also carries what the replica could
> not take, what it applied, and what it holds.

## A device that was replaced

A till breaks, another takes its place as the same register, and the old one,
repaired, comes back with sales nobody else has. Both send as one replica, so
your transport tells them apart — by a device's own credential, say — and you
hand what the former one sends to `receive_from_former`:

```rust,ignore
{{#include ../../snippets/src/server.rs:former}}
```

> **What happens:** its records are filed under the register as `receive`
> files them. Everything else it sends is the present till's to say, and is
> left out: settings, rows of a `both` table, deletes, what it applied and
> what it holds. Through `receive`, those would have the register provisioned
> again.
>
> **You say** which records tell how the register *is*, not what happened: the
> printer it has, its last report of its own health. Filed late, a row of the
> old till's whose version is not older would replace the present one's, and one
> the present till never sent would be added. Mark their codec
> `Codec::holder_only()`, and the old till's rows of them are left out too. Let
> no record of what happened point at such a table: what points at a row left
> out waits in the inbox. The mark does not reach what the old till sent through
> `receive` while it was the register: clear the register's rows of such a table
> as the new till takes its place.
>
> **You write** the way back: the receipt goes to that device, on a channel
> only it listens to, and your transport is not asked to send it. Each device
> numbers its own uploads, so the present till, hearing it, could forget sales
> that were never filed.

An error means the upload must come again, as with `receive`. Hand the device
no other message while it is not the replica: what the server sends the
register is for its present holder.

## What you know about a sender: `Senders`

`Anyone` files every replica's uploads as they are, in a plain transaction.

> **You write**, when your database cares who is writing — a role, a tenant
> setting your row policies read — or you want to stamp uploads with what you
> know of the sender:

```rust,ignore
{{#include ../../snippets/src/server.rs:senders}}
```

A register for which `known` answers `None` is one the server does not know:
its messages are dropped, with a log. `known` is told the replica's audience
too, for a server of several.

[`Server`]: ../api/server/magic_sync/run/server/struct.Server.html
