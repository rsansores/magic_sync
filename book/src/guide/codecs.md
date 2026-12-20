# How a row travels: codecs

A **codec** is a table's row type, and how its rows are turned into bytes and
back. The engine holds every table's codec in one list, and never names a
table itself.

> **You write** the list, parents before children
> (`examples/shop/rows/src/lib.rs`):

```rust,ignore
{{#include ../../../examples/shop/rows/src/lib.rs:codecs}}
```

## JSON or protobuf

`Codec::json` sends a row as a JSON object of its columns, each value as its
field's serde writes it — a 64-bit integer as its decimal text, which a
reader holding numbers as doubles would otherwise round: nothing else to
declare, as long as serde writes each field under its own name. A field with
`#[serde(rename = "…")]`, a `rename_all` on the row, or a part brought in with
`#[sqlx(flatten)]` that serde nests instead of flattening (give the field
`#[serde(flatten)]` too) makes every row of the table fail to encode, the first
time one travels. That is the simple way, and the one to start with.

`Codec::new` sends it as a protobuf message of your own, with a mapping each
way — smaller on the wire, and a schema a replica in another language can
generate code from:

```rust,ignore
{{#include ../../snippets/src/codecs.rs:codec}}
```

where `ProductRow` is a [`prost`] message:

```rust,ignore
{{#include ../../snippets/src/codecs.rs:message}}
```

and the two functions map the row to it and back, failing with a
`magic_sync::wire::MapError`, which any error converts into with `?`:

```rust,ignore
{{#include ../../snippets/src/codecs.rs:mapping}}
```

A row that does not encode is set aside on the server, for every replica
that was to get it; one that does not decode on a replica is refused there,
and reported. Either comes back once a fix lets it through.

A row's bytes are its **canonical form**: the same row always turns into
the same bytes. `Codec::json` writes the columns in the order of their names
and leaves a column whose value is null out — a replica reads a column that
is not there as null — so a column added, empty on every row, changes no
row's bytes. A protobuf message leaves out a field at its default and writes
the rest in the order of their tags already; give it no `map` field, whose
entries are written in no fixed order.

## The version of a mapping: `Codec::version`

What a codec writes of a row can change while its message and its columns
stay the same: a mapper that fills a field another way, or rounds a value
otherwise. The server cannot see that, so the host says it, by a label it
raises whenever the bytes a row turns into change:

```rust,ignore
{{#include ../../snippets/src/codecs.rs:version}}
```

The version is part of what the server declares of the table, beside its
columns and its rule. None declared is the empty version, the one every
build before versions declared. Keep the bytes of a fixed set of rows per
table in a file beside your tests, and a test that fails when they change:
that is what tells you to raise the version.

## What the server knows about a sender: `P` and `place`

`Codec<P>` carries a type `P` of yours: what the server knows about a replica
that sends something up (here `()`: nothing). Every row a replica uploads goes
through its codec's `place` function with the replica's id and that knowledge,
so a receipt is filed under the register that **sent** it — the transport says
which — whatever the row itself claims.

A multi-company shop would make `P` the register's company, read when the
upload arrives ([`Senders`](server.md#what-you-know-about-a-sender-senders)),
and stamp it on every receipt.

What the server writes along with the rows an upload files, a running total
or an index of its own, is the codec's `filed` ([Recipes](recipes.md#something-filed-with-every-row-a-replica-sends)).

[`prost`]: https://crates.io/crates/prost
