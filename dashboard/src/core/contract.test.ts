import { describe, expect, it } from 'vitest'
import type { Lifecycle, NoteKind, ReplicaState, RowState, WishState } from './contract/types.js'
import overview from './contract/fixtures/overview.js'
import listing from './contract/fixtures/listing.js'
import loads from './contract/fixtures/loads.js'
import progress from './contract/fixtures/progress.js'
import retention from './contract/fixtures/retention.js'
import rows from './contract/fixtures/rows.js'
import states from './contract/fixtures/states.js'
import wishes from './contract/fixtures/wishes.js'
import { parseTimestamp } from './time.js'

// The fixtures are checked field for field against the generated types by
// the type-check (`satisfies`); here, what a type cannot say.

// Exhaustive by type: a variant added on the engine's side fails to compile
// here until it is named.
const replicaStates = {
  awaiting_fix: 1,
  unreachable: 1,
  silent: 1,
  catching_up: 1,
  synced: 1,
} satisfies Record<ReplicaState, 1>
const rowStates = {
  holds: 1,
  outdated: 1,
  on_its_way: 1,
  missing: 1,
  leaving: 1,
  quarantined: 1,
} satisfies Record<RowState, 1>
const noteKinds = { row: 1, members: 1, assigned: 1, rerouted: 1, resync: 1 } satisfies Record<NoteKind, 1>
const lifecycles = {
  pending: 1,
  provisioning: 1,
  running: 1,
  suspended: 1,
  forgotten: 1,
} satisfies Record<Lifecycle, 1>
const wishStates = { pending: 1, waiting: 1, applied: 1, refused: 1, superseded: 1 } satisfies Record<
  WishState,
  1
>

const TIME_FIELDS = /(_at|^now|^oldest|_since|^since|^at)$/

function times(value: unknown, key = ''): [string, unknown][] {
  if (Array.isArray(value)) return value.flatMap((v) => times(v, key))
  if (value && typeof value === 'object') return Object.entries(value).flatMap(([k, v]) => times(v, k))
  return TIME_FIELDS.test(key) && value != null ? [[key, value]] : []
}

describe('the contract fixtures', () => {
  it('hold every state of a replica, every state of a row and every kind of note', () => {
    expect(new Set(overview.replicas.first.map((r) => r.state))).toEqual(new Set(Object.keys(replicaStates)))
    expect(new Set(rows.flatMap((r) => r.places.map((p) => p.state)))).toEqual(
      new Set(Object.keys(rowStates)),
    )
    expect(new Set(overview.health.parked.first.map((p) => p.kind))).toEqual(new Set(Object.keys(noteKinds)))
  })

  it('hold every replica of the overview in its state, in its order', () => {
    expect(states.replicas.map((r) => [r.replica, r.state])).toEqual(
      overview.replicas.first.map((r) => [r.replica, r.state]),
    )
  })

  it('hold every state of a wish', () => {
    expect(new Set(wishes.wishes.first.map((w) => w.state))).toEqual(new Set(Object.keys(wishStates)))
  })

  it('hold a replica held and one suspended, each with what it retains, and lifecycles the engine writes', () => {
    expect(new Set(retention.replicas.map((r) => r.lifecycle))).toEqual(new Set(['pending', 'suspended']))
    for (const r of retention.replicas) expect(r.notes).toBeGreaterThan(0)
    for (const r of overview.replicas.first) expect(Object.keys(lifecycles)).toContain(r.lifecycle)
  })

  it('hold a load open, held by a replica, and one finished the relay has not settled', () => {
    expect(loads.loads.map((l) => l.finished_at === null)).toEqual([true, false])
    expect(loads.loads.map((l) => l.held_by.length)).toEqual([1, 0])
  })

  it('write every time as the engine does, and every one reads', () => {
    const all = [overview, listing, progress, rows, states, wishes, retention, loads].flatMap((answer) =>
      times(answer),
    )
    expect(all.length).toBeGreaterThan(10)
    for (const [field, time] of all)
      expect([field, parseTimestamp(String(time))]).toEqual([field, expect.any(Number)])
    expect(overview.now).toMatch(/\.\d{6}Z$/)
  })
})
