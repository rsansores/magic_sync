// Generated from magic_sync::status by its test `the_dashboards_types_are_generated_from_these`: UPDATE_CONTRACT=1 rewrites it.

/** The contract these types describe: an answer of another is refused. */
export const CONTRACT = 2

/**
 * Where a replica stands, in one word: the first of these that applies.
 * Ordered worst first.
 */
export type ReplicaState = "awaiting_fix" | "unreachable" | "silent" | "catching_up" | "synced";

/**
 * Where a replica is in its life on the server. Not how it is doing — that
 * is its `ReplicaState`, shown beside.
 */
export type Lifecycle = "pending" | "provisioning" | "running" | "suspended" | "forgotten";

/**
 * What one row is to one replica.
 */
export type RowState = "holds" | "outdated" | "on_its_way" | "missing" | "leaving" | "quarantined";

/**
 * What a note asks for.
 */
export type NoteKind = "row" | "members" | "assigned" | "rerouted" | "resync";

/**
 * How far this replica is from having sent the server what it wrote, per
 * table: rows noted and not sent yet, rows sent the server has not said it
 * filed, and rows that cannot go as they are.
 */
export type UpProgress = { 
/**
 * The table.
 */
table: string, 
/**
 * Rows written and not sent yet.
 */
unsent: number, 
/**
 * Rows sent that the server has not said it filed.
 */
unfiled: number, 
/**
 * Rows that cannot go up as they are, until a build that can send them.
 */
set_aside: number, 
/**
 * When the oldest of these rows was written: by the replica's clock on
 * the replica, and on the server as it reckons it from the age the
 * replica said. `None` from a replica that does not say.
 */
oldest_at: string | null, };

/**
 * One table of a replica's backlog, and whether its rows wait.
 */
export type UpTable = { 
/**
 * Its rows wait, and hold the replica back: some cannot go as they
 * are, or the oldest was written longer than the server's
 * `behind_after` setting ago — or, of a replica that says no age,
 * some have not gone. Rows written a moment ago flow.
 */
waits: boolean, 
/**
 * The table.
 */
table: string, 
/**
 * Rows written and not sent yet.
 */
unsent: number, 
/**
 * Rows sent that the server has not said it filed.
 */
unfiled: number, 
/**
 * Rows that cannot go up as they are, until a build that can send them.
 */
set_aside: number, 
/**
 * When the oldest of these rows was written: by the replica's clock on
 * the replica, and on the server as it reckons it from the age the
 * replica said. `None` from a replica that does not say.
 */
oldest_at: string | null, };

/**
 * What a replica wrote and the server has not filed, as of when it said so.
 */
export type Backlog = { 
/**
 * Each table with something on its way.
 */
tables: Array<UpTable>, 
/**
 * When the replica said so.
 */
at: string, };

/**
 * One replica, from what the engine records about it: nothing here counts
 * the rows it should hold, so it costs the same for a fleet as for one.
 * Whether it is synced is exact all the same: a change it lacks is either a
 * note not yet planned, a message it has not confirmed, or set aside.
 */
export type ReplicaOverview = { 
/**
 * The replica.
 */
replica: string, 
/**
 * The audience it is of.
 */
audience: string, 
/**
 * Where it stands, in one word.
 */
state: ReplicaState, 
/**
 * Where it is in its life on the server: sent to (`provisioning`,
 * `running`), `suspended`, or `forgotten` while the host counts it
 * live. [`Engine::retention`] says what one suspended retains.
 */
lifecycle: Lifecycle, 
/**
 * Since when it is in that state — for one sent to, since it was last
 * made so: provisioned when it became live, or resumed.
 */
lifecycle_since: string, 
/**
 * When the mark it is suspended at was taken: it has been sent
 * nothing since, and the changes after it are kept for it. `None` for
 * one not suspended, or suspended before it confirmed a snapshot.
 */
marked_at: string | null, 
/**
 * Changes noted and not yet planned that may concern it.
 */
pending: number, 
/**
 * Messages written for it that the transport has not taken yet: what
 * waits for it, in order, while it cannot be reached.
 */
owed: number, 
/**
 * Changes the planner set aside that may concern it.
 */
parked: number, 
/**
 * Whether it has messages it has not said it applied.
 */
unconfirmed: boolean, 
/**
 * Rows set aside for it until a fix.
 */
quarantined: number, 
/**
 * Rows it sent that wait in the inbox until a fix, those a device that
 * was this replica before sent included.
 */
unfiled: number, 
/**
 * What of its own waits for a fix: its rows set aside until one (not
 * those held back behind them), the rows it sent that wait in the
 * inbox, and the changes of it alone the planner set aside. More than
 * none is what makes it `awaiting_fix`.
 */
awaiting_fix: number, 
/**
 * Sends to it that failed in a row.
 */
failures: number, 
/**
 * The last failed send's error — or, failing none, why what waited for
 * it was last dropped and it was provisioned again.
 */
last_error: string | null, 
/**
 * When it is tried again, while it waits out a failure.
 */
retry_at: string | null, 
/**
 * When it was last sent a message.
 */
sent_at: string | null, 
/**
 * When it last said it applied one.
 */
applied_at: string | null, 
/**
 * While it has messages it has not said it applied: since it last
 * moved — its last send or its last confirmation, whichever came later.
 * How long a replica has not answered.
 */
waiting_since: string | null, 
/**
 * When the server last heard from it: an upload of any kind.
 */
last_heard_at: string | null, 
/**
 * Why comparing its digests with what the server records last failed —
 * it took longer than the server's `compare_timeout` setting, or the
 * database failed — while no comparison has read what it holds to the
 * end since: digests not due yet, dropped out of date, or of no table
 * it compares, leave it shown.
 * They are compared again when it next sends them. Its uploads are
 * filed all the same.
 */
compare_failure: string | null, 
/**
 * When that comparison failed.
 */
compare_failed_at: string | null, 
/**
 * Digests of it kept to be compared and dropped out of date: the
 * server sent it more, or a later upload of it changed what they are
 * compared with — let go of a row it held, refused one, wrote a row of
 * a setting or answered a wish — before they were compared, or before a
 * difference they showed was acted on. Digests replaced by later ones
 * are not counted. A count that keeps rising is a replica never
 * compared: one so busy that what the server records of it moves on
 * each time before its digests are read.
 */
digests_dropped: number, 
/**
 * When digests of it were last dropped out of date.
 */
digests_dropped_at: string | null, 
/**
 * What it last said it wrote and the server has not filed, per table:
 * `None` until it says.
 */
backlog: Backlog | null, 
/**
 * When the server last filed a row of each table from it, by table.
 */
filed: Array<TableFiled>, 
/**
 * Its settings' wishes, by where they stand.
 */
wishes: WishCounts, 
/**
 * The tables it maps at another version than its audience declares —
 * one that never said a version maps every table at the empty one —
 * or holds rows of sent while it did: a refresh of such a table is not
 * sent it, and what was sent it meanwhile goes again once it says the
 * version declared. Empty while it is of every version declared.
 */
lagging: Array<TableLagging>, };

/**
 * How many replicas are in each state.
 */
export type ReplicaCounts = { 
/**
 * Replicas whose state is `awaiting_fix`.
 */
awaiting_fix: number, 
/**
 * Replicas whose state is `unreachable`.
 */
unreachable: number, 
/**
 * Replicas whose state is `silent`.
 */
silent: number, 
/**
 * Replicas whose state is `catching_up`.
 */
catching_up: number, 
/**
 * Replicas whose state is `synced`.
 */
synced: number, };

/**
 * One table over the replicas of a scope: every figure zero means each of
 * them holds it as it should. It is read without counting what any replica
 * should hold, or which of them a pending change will reach.
 */
export type TableOverview = { 
/**
 * The table.
 */
table: string, 
/**
 * The audience it is the table of: a table two audiences hold is
 * listed once for each, over its replicas.
 */
audience: string, 
/**
 * Every figure below is zero.
 */
synced: boolean, 
/**
 * Changes to its rows not yet planned.
 */
pending: number, 
/**
 * Changes to its rows the planner set aside until a fix.
 */
parked: number, 
/**
 * Rows sent and not confirmed yet.
 */
in_flight: number, 
/**
 * Rows set aside until a fix.
 */
quarantined: number, 
/**
 * Uploaded rows waiting in the inbox until a fix.
 */
unfiled: number, 
/**
 * Replicas with a row of it in flight, set aside or unfiled. A change
 * not yet planned is counted in `pending`, not here: who it goes to is
 * what planning decides.
 */
replicas: number, };

/**
 * The entries of a list a read asked for, and how many there are in all.
 */
export type Listed<T> = { 
/**
 * How many there are in all.
 */
total: number, 
/**
 * The first of them, up to the limit the read was given.
 */
first: Array<T>, };

/**
 * A change the planner set aside.
 */
export type Parked = { 
/**
 * The note's number.
 */
id: number, 
/**
 * What it asks for.
 */
kind: NoteKind, 
/**
 * The table it is of, for a row or a group — for a re-route, as SQL
 * names it.
 */
table: string | null, 
/**
 * The row's key, for a row.
 */
key: string | null, 
/**
 * The replica it is about.
 */
replica: string | null, 
/**
 * How many times it was planned and failed.
 */
attempts: number, 
/**
 * Why it failed last.
 */
last_error: string | null, 
/**
 * When it was set aside.
 */
parked_at: string | null, };

/**
 * A row set aside for one replica.
 */
export type Quarantined = { 
/**
 * The replica it is set aside for.
 */
replica: string, 
/**
 * Its table.
 */
table: string, 
/**
 * Its key.
 */
key: string, 
/**
 * Why it could not go, or could not be taken.
 */
reason: string, 
/**
 * When it was first set aside.
 */
first_at: string, 
/**
 * When it last failed.
 */
last_at: string, 
/**
 * How many times it failed.
 */
attempts: number, };

/**
 * What a replica sent that the server could not file: a row, or a delete.
 */
export type Unfiled = { 
/**
 * Its number in the inbox.
 */
id: number, 
/**
 * The replica that sent it, or that the device that sent it was before.
 */
replica: string, 
/**
 * The table of the row, or of the delete.
 */
table: string, 
/**
 * Why it could not be filed.
 */
reason: string, 
/**
 * When it first could not be filed.
 */
first_at: string, 
/**
 * When filing it last failed.
 */
last_at: string, 
/**
 * How many times filing it failed.
 */
attempts: number, };

/**
 * A replica that sends keep failing to.
 */
export type Failing = { 
/**
 * The replica.
 */
replica: string, 
/**
 * Sends to it that failed in a row.
 */
failures: number, 
/**
 * The last failed send's error.
 */
last_error: string | null, 
/**
 * When it is tried again.
 */
retry_at: string | null, };

/**
 * A replica that has said nothing for longer than it said it would.
 */
export type Silent = { 
/**
 * The replica.
 */
replica: string, 
/**
 * When the server last heard from it.
 */
last_heard_at: string, };

/**
 * When the server last filed a row of one table from a replica: a table
 * whose rows flow was filed a moment ago.
 */
export type TableFiled = { 
/**
 * The table.
 */
table: string, 
/**
 * When a row of it was last filed.
 */
last_filed_at: string, };

/**
 * A table a replica maps at another version than its audience declares,
 * or holds rows of it read otherwise.
 */
export type TableLagging = { 
/**
 * The table.
 */
table: string, 
/**
 * The version of its mapping the audience declares: empty, none.
 */
declared: string, 
/**
 * The version the replica last said it maps it at: `None`, it never
 * said one.
 */
said: string | null, 
/**
 * Rows of it the replica holds that go again once it says the version
 * declared: sent while it read the table otherwise, or written
 * otherwise since.
 */
lagged: number, };

/**
 * What the engine is waiting on, over a scope: each entry is either the
 * infrastructure (wait) or a bug (deploy a fix) — never data to repair by
 * hand. Lists are cut at the limit the read was given; `total` is uncut.
 */
export type Health = { 
/**
 * Nothing waits for a fix. A replica out of reach is not unhealthy — it
 * is the network's to settle, and listed in `failing`; nor is a
 * backlog, unless it stops draining, which `oldest` shows.
 */
healthy: boolean, 
/**
 * Changes noted and not yet planned.
 */
pending: number, 
/**
 * When the oldest change not yet planned was noted.
 */
oldest: string | null, 
/**
 * Changes the planner set aside until a fix.
 */
parked: Listed<Parked>, 
/**
 * Rows set aside for a replica until a fix.
 */
quarantine: Listed<Quarantined>, 
/**
 * What replicas sent that waits in the inbox until a fix.
 */
inbox: Listed<Unfiled>, 
/**
 * Replicas that sends keep failing to.
 */
failing: Listed<Failing>, 
/**
 * Replicas whose state is `silent` — they have said nothing for longer
 * than they said they would: off, or cut off — the longest quiet first.
 * Not unhealthy, as one out of reach is not.
 */
silent: Listed<Silent>, };

/**
 * The rows held that the job that fingerprints what was sent before left
 * without a fingerprint for good, by why — each counted once, under the
 * first of these that holds. None holds `Baseline::done` back. A row sent
 * again has its fingerprint from the send, and leaves these; and another
 * sweep, begun while rows are `missing`, looks at them again.
 */
export type Unhashable = { 
/**
 * Its replica is of no audience this build declares, or its audience
 * holds no such table: nothing the engine plans sends it.
 */
no_audience: number, 
/**
 * Its key no longer parses as its table's key, or not as the engine
 * writes one: its type changed since it was sent.
 */
unparsable_key: number, 
/**
 * The row is gone from the server, and its replica did not refuse its
 * delete: what goes of it is a delete, if anything.
 */
gone: number, 
/**
 * It changed since it was sent, and no change of it, retry, setting
 * aside or provisioning of its replica is still to be planned: the
 * engine does not send it again until it changes again.
 */
stale: number, };

/**
 * The job that fingerprints each row a replica holds as it was sent
 * (`sync.held.sent_hash`), for the rows sent before the engine kept the
 * fingerprints: the relay takes them a batch at a time beside its passes,
 * sending nothing. Every row sent since has its fingerprint from the send.
 * Engine-wide: it counts every replica's rows, whatever the scope.
 *
 * A row its replica refused is counted nowhere: what it holds the server
 * does not know, and the engine sends it again whatever it was sent.
 */
export type Baseline = { 
/**
 * The job went over every row held without a fingerprint, and took
 * every one that can have one: `missing` is none. The rows in `never`
 * do not hold it back.
 */
done: boolean, 
/**
 * Rows the job fingerprinted.
 */
hashed: number, 
/**
 * Rows held without a fingerprint that may still have one: exact once
 * the job went over them all, and at most that many while a sweep goes
 * — a row sent meanwhile has its fingerprint before the job reaches it.
 * Those it went over and could not fingerprint yet — their table not
 * loading, a row not encoding, a send of the row still to go, which
 * fingerprints it — it tries again when the relay starts and on its
 * retry timer, unless a send fingerprints them first.
 */
missing: number, 
/**
 * Rows held without a fingerprint that will never have one, by why:
 * as the job found them, so far in a sweep under way.
 */
never: Unhashable, 
/**
 * When the job should be done, at the pace it has gone so far: `None`
 * when it is, or has not begun.
 */
finishes_at: string | null, };

/**
 * `Engine::overview`: everything a dashboard shows first, in one read.
 * Its size does not grow with the fleet: the replicas are counted per
 * state, and listed worst first up to the limit; `Engine::listing` pages
 * through the rest.
 */
export type Overview = { 
/**
 * The contract this answer serializes as: `CONTRACT`.
 */
contract: number, 
/**
 * The server's time when the answer was read: every time in it is the
 * server's, and how long ago one was is measured from this.
 */
now: string, 
/**
 * What the engine waits on.
 */
health: Health, 
/**
 * How many replicas are in each state.
 */
states: ReplicaCounts, 
/**
 * The replicas that need attention most, worst first.
 */
replicas: Listed<ReplicaOverview>, 
/**
 * Each table the server sends down, parents first.
 */
tables: Array<TableOverview>, 
/**
 * How far the fingerprints of what replicas were sent before the
 * engine kept them are taken: engine-wide, whatever the scope.
 */
baseline: Baseline, };

/**
 * `Engine::listing`: one page of the replicas, worst first.
 */
export type Listing = { 
/**
 * The contract this answer serializes as: `CONTRACT`.
 */
contract: number, 
/**
 * The server's time when the answer was read.
 */
now: string, 
/**
 * The state the page was asked for (`None`: every state).
 */
state: ReplicaState | null, 
/**
 * Where in the list the page begins.
 */
offset: number, 
/**
 * The page.
 */
replicas: Listed<ReplicaOverview>, };

/**
 * Where one replica stands, in one word.
 */
export type StateEntry = { 
/**
 * The replica.
 */
replica: string, 
/**
 * The audience it is of.
 */
audience: string, 
/**
 * Where it stands.
 */
state: ReplicaState, };

/**
 * `Engine::states`: where every replica of a scope stands, in one word
 * each, worst first — what a map of the fleet colours it by, with no
 * figure beside.
 */
export type States = { 
/**
 * The contract this answer serializes as: `CONTRACT`.
 */
contract: number, 
/**
 * The server's time when the answer was read.
 */
now: string, 
/**
 * Every replica of the scope.
 */
replicas: Array<StateEntry>, };

/**
 * One table on one replica, counted from what the replica acknowledged
 * applying. `holds - outdated` of `should` is how far along it is; the
 * numbers never count a row as held that the replica has not confirmed.
 * Every row the engine sent it is in exactly one of `holds`, `in_flight`
 * and `to_remove`, until it confirms having let go of it.
 */
export type TableProgress = { 
/**
 * The table.
 */
table: string, 
/**
 * Rows its rules say it should hold, and those it holds because another
 * row it holds points at them. For a table that only travels with
 * others, what the engine decided to send it.
 */
should: number, 
/**
 * Rows it should hold and has confirmed it holds.
 */
holds: number, 
/**
 * Of those, rows changed since: a newer version is on its way or owed.
 */
outdated: number, 
/**
 * Rows it should hold, sent and not confirmed yet.
 */
in_flight: number, 
/**
 * Rows it was sent and should no longer hold: on their way out, until
 * it confirms it let go of them.
 */
to_remove: number, 
/**
 * Rows set aside for it until a fix.
 */
quarantined: number, };

/**
 * How far one replica is from holding what it should.
 */
export type ReplicaProgress = { 
/**
 * The replica.
 */
replica: string, 
/**
 * The audience it is of.
 */
audience: string, 
/**
 * Each table the server sends down, parents first.
 */
tables: Array<TableProgress>, };

/**
 * `Engine::progress`: how far each replica of a scope is from holding
 * what it should.
 */
export type Progress = { 
/**
 * The contract this answer serializes as: `CONTRACT`.
 */
contract: number, 
/**
 * Each replica of the scope.
 */
replicas: Array<ReplicaProgress>, };

/**
 * How what a replica is owed of a table is being delivered.
 */
export type Delivery = "settled" | "waiting" | "sending" | "stalled";

/**
 * How much of one table one replica holds and is owed, as the engine last
 * planned it: a change it has not planned yet is in `pending` and in no
 * other number. A row refused is in `quarantined` alone.
 */
export type TableCounts = { 
/**
 * The replica.
 */
replica: string, 
/**
 * The audience it is of.
 */
audience: string, 
/**
 * How what it is owed of the table is being delivered.
 */
delivery: Delivery, 
/**
 * Rows its rules say it should hold: those of `holds`, `sending` and
 * `queued`, and those set aside that it should. For a table that only
 * travels with others, what the engine decided to send it.
 */
should: number, 
/**
 * Rows it should hold and has confirmed it holds, of whatever version.
 */
holds: number, 
/**
 * Rows it should hold, sent — or sent again, changed — and not
 * confirmed yet.
 */
sending: number, 
/**
 * Rows it should hold whose message has not been sent yet.
 */
queued: number, 
/**
 * Rows its rules do not send it, held because another row it holds
 * points at them: in none of the other numbers. None for a table that
 * only travels with others.
 */
referenced: number, 
/**
 * Rows it was sent and should no longer hold, until it confirms it let
 * go of them.
 */
to_remove: number, 
/**
 * Rows set aside for it until a fix.
 */
quarantined: number, 
/**
 * Changes not planned yet that may change these numbers, those that
 * wait for a fix included.
 */
pending: number, };

/**
 * `Engine::counts`: how much of one table each replica of a scope holds
 * and is owed.
 */
export type Counts = { 
/**
 * The contract this answer serializes as: `CONTRACT`.
 */
contract: number, 
/**
 * The table.
 */
table: string, 
/**
 * Each replica of the scope whose audience holds the table.
 */
replicas: Array<TableCounts>, };

/**
 * Where one row stands on one replica.
 */
export type RowPlace = { 
/**
 * The replica.
 */
replica: string, 
/**
 * The audience it is of.
 */
audience: string, 
/**
 * What the row is to it.
 */
state: RowState, };

/**
 * `Engine::row_progress`: where one row stands on each replica of a scope
 * that holds it, should, or is owed it.
 */
export type RowProgress = { 
/**
 * The contract this answer serializes as: `CONTRACT`.
 */
contract: number, 
/**
 * Each replica of the scope the row is something to.
 */
places: Array<RowPlace>, };

/**
 * Where a wish stands: what its replica answered to it, or that it has
 * not yet.
 */
export type WishState = "pending" | "waiting" | "applied" | "refused" | "superseded";

/**
 * How many of a replica's wishes stand where: those it carried out are
 * the rest.
 */
export type WishCounts = { 
/**
 * Not answered yet.
 */
pending: number, 
/**
 * Waiting until the replica can carry them out.
 */
waiting: number, 
/**
 * Refused by the replica.
 */
refused: number, 
/**
 * Superseded: the setting changed on the replica first.
 */
superseded: number, };

/**
 * One wish, as `Engine::wishes` lists it.
 */
export type WishEntry = { 
/**
 * The replica it is for.
 */
replica: string, 
/**
 * The setting's table.
 */
table: string, 
/**
 * The setting row's key.
 */
key: string, 
/**
 * Where it stands.
 */
state: WishState, 
/**
 * Why, for an answer that says: refused, superseded or waiting.
 */
reason: string | null, 
/**
 * What the host said of it when it wished it.
 */
note: string | null, 
/**
 * When it was wished.
 */
wished_at: string, 
/**
 * When the replica answered it, by its clock.
 */
answered_at: string | null, };

/**
 * `Engine::wishes`: one page of the wishes of a scope's replicas, those
 * that need attention first.
 */
export type WishListing = { 
/**
 * The contract this answer serializes as: `CONTRACT`.
 */
contract: number, 
/**
 * The server's time when the answer was read.
 */
now: string, 
/**
 * The state the page was asked for (`None`: every state).
 */
state: WishState | null, 
/**
 * Where in the list the page begins.
 */
offset: number, 
/**
 * The page.
 */
wishes: Listed<WishEntry>, };

/**
 * One replica held or suspended, and what the engine keeps for it.
 */
export type Retained = { 
/**
 * The replica.
 */
replica: string, 
/**
 * The audience it is of.
 */
audience: string, 
/**
 * Its partition.
 */
partition: string | null, 
/**
 * `pending` or `suspended`.
 */
lifecycle: Lifecycle, 
/**
 * Since when it is.
 */
since: string, 
/**
 * The mark it is held or suspended at: `None` for one suspended before
 * it confirmed a snapshot, which retains nothing — it is provisioned
 * from scratch when it resumes.
 */
mark: number | null, 
/**
 * When that mark was taken.
 */
marked_at: string | null, 
/**
 * Notes kept for it: of its partition, or of none, written after the
 * mark — and, of one suspended, those not sent it by then.
 */
notes: number, 
/**
 * What they take, as stored.
 */
bytes: number, 
/**
 * Of those, the notes written in the last day: how fast it grows.
 */
notes_last_day: number, 
/**
 * What those take.
 */
bytes_last_day: number, 
/**
 * It retains more than `alarm_bytes`: an alarm, for an operator to
 * resume it or forget it — the engine does neither.
 */
alarm: boolean, };

/**
 * What `Engine::retention` answers: every replica of a scope held or
 * suspended, and what the engine keeps for it.
 */
export type Retention = { 
/**
 * The contract this answer serializes as: `CONTRACT`.
 */
contract: number, 
/**
 * The server's time when the answer was read.
 */
now: string, 
/**
 * Bytes of notes past which a replica's retention is an alarm, as the
 * relay last started with (its `retention_alarm` setting): `None`, never.
 */
alarm_bytes: number | null, 
/**
 * Each replica of the scope that is pending or suspended, those that
 * retain the most first.
 */
replicas: Array<Retained>, };

/**
 * One bulk load not settled yet.
 */
export type BulkLoad = { 
/**
 * Its number, as the load's `id` answers it.
 */
id: number, 
/**
 * The partition it writes.
 */
partition: string, 
/**
 * What the host said it is.
 */
why: string, 
/**
 * The mark it began at.
 */
mark: number, 
/**
 * When it began.
 */
began_at: string, 
/**
 * When it was finished: the relay's next pass settles it. `None`: open,
 * for as long as the host leaves it so.
 */
finished_at: string | null, 
/**
 * The replicas the host said have what it writes.
 */
held_by: Array<string>, };

/**
 * What `loads` answers: every bulk load not settled yet.
 */
export type Loads = { 
/**
 * The contract this answer serializes as: `CONTRACT`.
 */
contract: number, 
/**
 * The server's time when the answer was read.
 */
now: string, 
/**
 * Each load open, or finished and not settled by the relay yet, the
 * oldest first.
 */
loads: Array<BulkLoad>, };
