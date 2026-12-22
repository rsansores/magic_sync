import { describe, expect, it } from 'vitest'
import type { States } from './contract/types.js'
import states from './contract/fixtures/states.js'
import { clustersFrom, gridOf, into, levelUnder, tilesOf, type Level, type Place, type Tile } from './grid.js'
import { translator } from './i18n.js'

const t = translator('en')
const id = (n: number) => `00000000-0000-7000-8000-${String(n).padStart(12, '0')}`

// A fleet of eight in two regions and three stores; register 8 is placed
// nowhere.
const fleet: States = {
  ...states,
  replicas: [
    [1, 'synced'],
    [2, 'catching_up'],
    [3, 'synced'],
    [4, 'awaiting_fix'],
    [5, 'synced'],
    [6, 'silent'],
    [7, 'synced'],
    [8, 'synced'],
  ].map(([n, state]) => ({ replica: id(n as number), audience: 'registers', state: state as 'synced' })),
}
const levels: Level[] = [
  { key: 'region', label: 'Region' },
  { key: 'store', label: 'Store' },
]
const where: Record<number, [Place, Place]> = {
  1: [
    { key: 'n', label: 'North' },
    { key: 'n1', label: 'Harbour' },
  ],
  2: [
    { key: 'n', label: 'North' },
    { key: 'n1', label: 'Harbour' },
  ],
  3: [
    { key: 'n', label: 'North' },
    { key: 'n2', label: 'Airport' },
  ],
  4: [
    { key: 'n', label: 'North' },
    { key: 'n2', label: 'Airport' },
  ],
  5: [
    { key: 's', label: 'South' },
    { key: 's1', label: 'Market' },
  ],
  6: [
    { key: 's', label: 'South' },
    { key: 's1', label: 'Market' },
  ],
  7: [
    { key: 's', label: 'South' },
    { key: 's1', label: 'Market' },
  ],
}
const placeOf = (replica: string, level: string) =>
  where[Number(replica.slice(-2))]?.[level === 'region' ? 0 : 1] ?? null
const tiles = tilesOf(fleet, t, { name: (r) => `Register ${Number(r.slice(-2))}` })
const names = (tiles: { name: string }[]) => tiles.map((x) => x.name)

describe('tilesOf', () => {
  it('makes a tile of every replica, in the engine’s words unless the host combines its own', () => {
    expect(tiles.map((x) => x.standing.tone)).toEqual([
      'ok',
      'moving',
      'ok',
      'attention',
      'ok',
      'silent',
      'ok',
      'ok',
    ])
    const offline = { state: 'offline', tone: 'off' as const, label: 'Offline' }
    const combined = tilesOf(fleet, t, { standing: (r) => (r === id(1) ? offline : null) })
    expect(combined[0]!.standing).toEqual(offline)
    expect(combined[0]!.name).toBe(id(1).slice(-12))
  })
})

describe('gridOf', () => {
  it('is one cluster of every tile, worst first, with no levels', () => {
    const grid = gridOf(tiles)
    expect([grid.level, grid.deeper, grid.clusters.length, grid.total]).toEqual([null, null, 1, 8])
    expect(names(grid.clusters[0]!.tiles).slice(0, 3)).toEqual(['Register 4', 'Register 6', 'Register 2'])
    expect(grid.tones).toMatchObject({ attention: 1, silent: 1, moving: 1, ok: 5 })
  })

  it('clusters by the first level, the worst cluster first and the replicas placed nowhere last', () => {
    const grid = gridOf(tiles, { levels, placeOf, nowhere: 'No place' })
    expect([grid.level, grid.deeper]).toEqual(['region', 'store'])
    expect(grid.clusters.map((c) => [c.label, c.trouble, c.tiles.length, c.worst])).toEqual([
      ['North', 2, 4, 'attention'],
      ['South', 1, 3, 'silent'],
      ['No place', 0, 1, 'ok'],
    ])
  })

  it('clusters by the level asked, and narrows to the places of its trail', () => {
    const byStore = gridOf(tiles, { levels, placeOf, level: 'store' })
    expect(byStore.clusters.map((c) => c.label)).toEqual(['Airport', 'Market', 'Harbour', ''])
    const north = gridOf(tiles, {
      levels,
      placeOf,
      level: 'store',
      within: [{ level: 'region', key: 'n', label: 'North' }],
    })
    expect([north.total, north.deeper, north.clusters.map((c) => c.label)]).toEqual([
      4,
      null,
      ['Airport', 'Harbour'],
    ])
  })

  it('shows only the tiles in the state asked', () => {
    const grid = gridOf(tiles, { levels, placeOf, state: 'synced' })
    expect([grid.total, grid.clusters.map((c) => c.trouble)]).toEqual([5, [0, 0, 0]])
  })
})

describe('into and levelUnder', () => {
  it('go one level down into a cluster, and the breadcrumb leads back up', () => {
    const top = gridOf(tiles, { levels, placeOf })
    const trail = into(top, top.clusters[0]!)
    expect(trail).toEqual([{ level: 'region', key: 'n', label: 'North' }])
    expect(levelUnder(levels, trail)).toBe('store')
    expect(levelUnder(levels, [])).toBe('region')
    // The last level has none under it: the trail narrows, the level stays.
    expect(levelUnder(levels, [...trail, { level: 'store', key: 'n2', label: 'Airport' }])).toBe('store')
  })

  it('do not go into the tiles placed nowhere, nor anywhere without levels', () => {
    const top = gridOf(tiles, { levels, placeOf })
    expect(into(top, top.clusters.at(-1)!)).toEqual([])
    const flat = gridOf(tiles)
    expect(into(flat, flat.clusters[0]!)).toEqual([])
  })
})

describe('payloads', () => {
  it('carry what the host says of a replica on its tile, and on none it says nothing of', () => {
    const tiles = tilesOf(fleet, t, {
      payload: (replica) => (replica === id(4) ? { openable: true } : undefined),
    })
    expect(tiles.find((tile) => tile.replica === id(4))?.payload).toEqual({ openable: true })
    expect(tiles.filter((tile) => 'payload' in tile)).toHaveLength(1)
    const grid = gridOf(tiles)
    expect(grid.clusters[0]!.tiles[0]).toMatchObject({ replica: id(4), payload: { openable: true } })
  })
})

describe('clustersFrom', () => {
  // The host's server placed the tiles itself, in its order, and says of
  // each place whether a person may open it a level down.
  const tile = (n: number, state: string): Tile<{ openable: boolean }> => ({
    replica: id(n),
    name: `Register ${n}`,
    audience: 'registers',
    standing: {
      state,
      tone: state === 'synced' ? 'ok' : state === 'silent' ? 'silent' : 'attention',
      label: state,
    },
    payload: { openable: n % 2 === 0 },
  })

  it('keeps the server’s order of places and of tiles, and counts what is not settled', () => {
    const clusters = clustersFrom([
      {
        key: 's',
        label: 'South',
        tiles: [tile(1, 'synced'), tile(2, 'synced')],
        payload: { drillable: true },
      },
      { key: 'n', label: 'North', tiles: [tile(3, 'synced'), tile(4, 'awaiting_fix'), tile(5, 'silent')] },
      { key: null, label: null, tiles: [tile(6, 'silent')] },
    ])
    expect(clusters.map((c) => [c.key, c.label, c.trouble, c.worst])).toEqual([
      ['s', 'South', 0, 'ok'],
      ['n', 'North', 2, 'attention'],
      ['', '', 1, 'silent'],
    ])
    expect(clusters[1]!.tiles.map((x) => x.replica)).toEqual([id(3), id(4), id(5)])
    expect(clusters[0]!.payload).toEqual({ drillable: true })
    expect('payload' in clusters[1]!).toBe(false)
    expect(clusters[1]!.tiles[1]!.payload).toEqual({ openable: true })
    expect(
      into(
        { level: 'region', deeper: 'store', trail: [], clusters, total: 6, tones: grid().tones },
        clusters[1]!,
      ),
    ).toEqual([{ level: 'region', key: 'n', label: 'North' }])
  })

  it('labels the tiles placed nowhere as the host says, and has nothing of no places', () => {
    const [nowhere] = clustersFrom([{ key: null, label: null, tiles: [] }], { nowhere: 'Unplaced' })
    expect(nowhere).toEqual({ key: '', label: 'Unplaced', tiles: [], trouble: 0, worst: 'ok' })
    expect(clustersFrom([])).toEqual([])
  })
})

const grid = () => gridOf(tilesOf(fleet, t))
