# The dashboard

The engine answers what a dashboard asks ([Progress and
health](progress.md)); `magic_sync_dashboard`, on npm, draws it in Vue 3. In
between are your handlers: the dashboard fetches nothing, and the engine
serves no HTTP. That is on purpose — *who may see which replicas* is your
system's question, asked behind your login, and the engine only takes the
answer as a scope.

![The shop's head office: one register refusing a product, another silent](../images/dashboard.png)

## The handlers

> **You write** the reads, in whatever your server is built with. The
> shop's, in axum (`examples/shop/server/src/main.rs`):

```rust,ignore
{{#include ../../../examples/shop/server/src/main.rs:dashboard}}
```

The shop has no login, so it asks over every register (`Scope::All`). A
system with one answers for the caller instead: a customer's partition
(`Scope::Partition`), one kind of replica (`Scope::Audience`), or the
replicas this user may see (`Scope::Replicas(&ids)`). Each read takes a connection and reads one snapshot
of its own. The answers serialize as they are; return them untouched, and the
dashboard of the same version reads them — an answer of another contract
version it refuses, saying so, rather than draw it wrong.

The engine's words for what failed — a driver's error, why a row was
refused, why comparing a replica's digests failed, a replica's database
refusing a wish or a handler panicking — name tables, columns and hosts. A
server that keeps them in its log answers every answer that can hold them
redacted: `overview.redacted()` and `listing.redacted()` — every
`last_error` and `compare_failure` none and every `reason` empty, how many
failed and when (`compare_failed_at`) kept — and `wishes.redacted()`, whose
reasons keep the engine's part alone (`this replica's database refuses
it`, `its handler panicked`, `this build cannot read the row wished`) and a
handler's own reasons, which are yours, whole — so a handler answers with
words for an operator, never an error's text. The other
answers (`states`, `progress`, `rows`, `loads`, `retention`) hold none. A
replica's own `ReplicaStatus` keeps its words, for a screen on the
replica.
With the `utoipa` feature, every answer has its schema for your OpenAPI
([Set up a project](setup.md#what-a-host-may-add)).

> **What happens:** the overview reads only what the engine records, so it
> answers in milliseconds for hundreds of replicas that are caught up — a
> fifth of a second at worst, while a whole fleet has rows on their way — and
> the page can ask every few seconds. It counts every replica but lists only
> the worst twenty; the listing pages through the rest, in one state or all.
> The states are every replica's state in a word, and nothing else — some
> 15 ms over 4000 — for a tile of each. Progress counts what one
> replica should hold: ask it for the one being looked at, not for the fleet.

## The page

```sh
pnpm add magic_sync_dashboard
```

> **You write** the fetching, and your names for what the engine knows by
> id. The shop's (`examples/shop/web/src/App.vue`), where `api` is a `fetch`
> of each handler above (`examples/shop/web/src/api.ts`):

```ts
{{#include ../../../examples/shop/web/src/App.vue:script}}
```

```vue
{{#include ../../../examples/shop/web/src/App.vue:dashboard}}
```

and its styles, once, where the app starts (`examples/shop/web/src/main.ts`):

```ts
import 'magic_sync_dashboard/styles.css'
```

> **What happens:** a banner says in one line where things stand — green,
> *everything is in sync*, most of the time; amber while changes are on their
> way or a replica is out of reach; red when something waits for a fix. Under
> it, a counter per state, each a filter; a tile per replica, coloured by its
> state, worst first; and the replicas that need attention, each in one
> sentence — *1 row set aside*, *last heard 6 min. ago*, *14 changes on their
> way* — every one of them, from the states, a page at a time, the sentence
> of each whose row is at hand. The tables and the problems, each with its reason, are a tab away.
> Picking a state, or turning a page, sets `filter` or `offset`; you fetch
> that page of the listing. Without a listing, the dashboard shows the
> overview's worst and says how many there are in all. Clicking a tile or a
> replica sets `selected`; you fetch its progress and the listing over it
> alone (`Scope::Replicas(&[id])`: its row, whatever page it is on), and
> its page shows when it was last heard and whether what it writes goes up
> live, what it has to send, to confirm and set aside, and only the tables
> that wait — to it, with how far along each is and what is on its way; from
> it, with how long its oldest row has waited, and whether the server judges
> that its rows wait — every other table, up one whose rows go up live,
> folded into one line. How long ago
> something happened is measured from the server's `now` in the answer,
> moved on by the time passed in the page — the browser's clock is never
> compared with the server's.

## Silent

A replica says it is there: when nothing else has gone up for
`Outbox::keepalive_every` (a minute), it sends a message with nothing in it
but its backlog, and says the cadence. The server keeps when it last heard
from it, and a replica that has said nothing for three of its keepalives
(`Settings::silent_after_keepalives`) is *silent* — off, or cut off. The
shop's registers say it every 5 s, so one you stop, or take offline, is
silent within 15 s. A silent replica is not unhealthy, as one out of reach
is not: nothing waits for a fix, and it catches up once it is back.

## What only your system knows

The engine knows what it records: whether each replica holds what it should,
and when it last heard from it. Your system knows more — where each replica
is, whether its link is up, how you group your tables — and gives it to the
dashboard as functions:

- **Places.** `levels` (`[{ key: 'region', label: 'Region' }, …]`, the
  widest first) and `placeOf(replica, level)`: the tiles gather in a cluster
  per place, the worst first, and a cluster's header leads a level down;
  `v-model:level` and `v-model:within` are the level and the trail, for your
  URL.
- **Groups.** `group(table)` → `{ key, label, order }`: a replica's tables
  roll up in your groups; a group that waits shows its tables that wait
  under its name, and every settled table is folded into one line.
- **Checks.** `checks(replica)` → `[{ key, label, status, line }]`, read
  before the engine's own: a passing check stays quiet, one that fails says
  why in its colour. The slot `replica-extra` takes whatever else you show
  of a replica.

A system with a design system of its own draws the same with its own parts,
through `useSyncDashboard` and the functions of `magic_sync_dashboard/core`
— and may combine its checks and the engine's state into states of its own
(`combine`, which the ready-made dashboard takes too): *offline* when its
link is down, before anything the engine says. Those states filter the
tiles and the replicas that need attention (`v-model:state`), and the
counters count them once you pass the states, which hold every replica:
without them, the counters are the engine's counts.

A system whose server judges its replicas itself — weighing what only it
knows, over every replica rather than the page's — passes its judgement as
it is: `standings`, where each replica stands, ahead of `combine` and the
engine; `counts`, the counters as it counted them. A system whose server
places the replicas passes its clusters through `clustersFrom`, in its
order, and a tile or a cluster carries a `payload` of its own — whether a
person may open it, say.

## Where one row is

"Which registers hold this product?" is asked next to the product, in your own
listing — not on the dashboard, which knows rows only by key. The shop puts a
*who holds it?* link on each product: it asks the `row` handler with the
product's id (`places`, above), and shows the answer with `RowPlaces`, under
the product:

```vue
{{#include ../../../examples/shop/web/src/App.vue:row}}
```

> **What happens:** each register, and where the row stands on it — holds it,
> holds an older version, on its way, letting it go, or set aside. In a system
> with many listings, the same link on each listing of a table that travels
> answers "which units hold this operator", "which hold this order".

## Wishes

A replica's line says how many wishes of its settings it has not carried
out, is waiting to, refused, or found changed there first ([Settings and
wishes](settings.md)); a replica with one it has not answered is catching
up. One waiting is answered — the replica tries it again by itself, and its
reason says what it waits for — so it does not keep the replica from synced.
`Engine::wishes` lists them — those that need attention first — for
`WishList` to show, each with its replica's answer and why.

## Its look and its words

Its look is CSS variables (`--msd-accent`, `--msd-ok`, …) you may set to your
own tokens on any ancestor; the defaults keep every text at a contrast of
4.5:1 or more, which a test of the stylesheet holds them to. Its words are
English or Spanish, following your `vue-i18n` locale, each a whole sentence
whose counts take the locale's plural forms — or your own: `translate` says
every message with your translator, given its key and its parameters raw,
and `formats` says how long ago, until when and how long in your own way.
A system with a design system of
its own skips the ready-made component and draws the same answers with its
own parts, through `useSyncDashboard` and the sentence functions of
`magic_sync_dashboard/core`: the package's README says how.

## One version, both sides

The dashboard's types are generated from the engine's (`status.rs`'s test
writes `dashboard/src/core/contract/types.ts`), and the engine's own test
writes what it answers, every state and every kind of problem, into the
dashboard's fixtures, which its type-check holds field for field to those
types. A field renamed on one side fails the other's build. Release and
upgrade the crate and the package together: they carry the same version.
