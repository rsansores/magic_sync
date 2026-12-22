// The fleet as tiles, one per replica, coloured by where each stands. A
// host that knows where its replicas are (a region, a store, a route) gives
// the levels it places them at, and the tiles gather in clusters, one per
// place; a host that knows nothing of the kind has one cluster of them all.

import type { States } from './contract/types.js'
import { nameOf } from './derive.js'
import { collator } from './format.js'
import type { Translate } from './i18n.js'
import { engineStanding, rankOf, tones, type Standing, type Tone } from './standing.js'

/** One replica, as a tile; `payload` is what the host says of it besides —
 * whether a person may open it, where it leads. */
export interface Tile<P = unknown> {
  replica: string
  name: string
  audience: string
  standing: Standing
  payload?: P
}

export interface TileOptions<P = unknown> {
  /** The host's name for a replica; the end of its id otherwise. */
  name?: (replica: string) => string | undefined
  /** Where a replica stands, when the host combines states of its own; the
   * engine's state otherwise. */
  standing?: (replica: string, state: string) => Standing | null | undefined
  /** What the host says of a replica besides, carried on its tile. */
  payload?: (replica: string) => P | undefined
}

/** Every replica of `Engine::states`, as a tile. */
export function tilesOf<P = unknown>(states: States, t: Translate, options: TileOptions<P> = {}): Tile<P>[] {
  return states.replicas.map((e) => {
    const tile: Tile<P> = {
      replica: e.replica,
      name: nameOf(options, e.replica),
      audience: e.audience,
      standing: options.standing?.(e.replica, e.state) ?? engineStanding(e.state, t),
    }
    const payload = options.payload?.(e.replica)
    return payload === undefined ? tile : { ...tile, payload }
  })
}

/** A way the host places its replicas: `{ key: 'region', label: 'Region' }`. */
export interface Level {
  key: string
  label: string
}

/** Where a replica is, at one level. */
export interface Place {
  key: string
  label: string
}

/** One step of the way down: the place the grid is narrowed to, at a level. */
export interface Crumb {
  level: string
  key: string
  label: string
}

/** The tiles of one place, worst first; `payload` is what the host says of
 * the place besides — whether a person may open it a level down. */
export interface Cluster<P = unknown, C = unknown> {
  /** The place's key; `''` for the tiles the host placed nowhere. */
  key: string
  label: string
  tiles: Tile<P>[]
  /** Tiles not settled. */
  trouble: number
  /** The worst tone of its tiles. */
  worst: Tone
  payload?: C
}

export interface Grid<P = unknown, C = unknown> {
  /** The level the clusters are of; `null` with no levels. */
  level: string | null
  /** The level a cluster's header leads down to; `null` at the last. */
  deeper: string | null
  /** The places the grid is narrowed to, from the top. */
  trail: Crumb[]
  clusters: Cluster<P, C>[]
  /** The tiles shown, and how many stand in each tone. */
  total: number
  tones: Record<Tone, number>
}

export interface GridOptions {
  /** The levels the host places replicas at, the widest first. */
  levels?: Level[]
  /** Where a replica is at a level; `null` when nowhere. */
  placeOf?: (replica: string, level: string) => Place | null | undefined
  /** The level to cluster by; the first level otherwise. */
  level?: string | null
  /** Only the tiles under these places. */
  within?: Crumb[]
  /** Only the tiles in this state. */
  state?: string | null
  /** The label of the cluster of tiles placed nowhere. */
  nowhere?: string
  locale?: string
}

const zeros = () => Object.fromEntries(tones.map((tone) => [tone, 0])) as Record<Tone, number>

/** How many of `tiles` are not settled, and the worst tone of them: what a
 * cluster says of its tiles, however they were placed. */
function standingOf(tiles: Tile[]): Pick<Cluster, 'trouble' | 'worst'> {
  let worst: Tone = 'ok'
  let trouble = 0
  for (const tile of tiles) {
    if (tile.standing.tone !== 'ok') trouble += 1
    if (rankOf(tile.standing.tone) < rankOf(worst)) worst = tile.standing.tone
  }
  return { trouble, worst }
}

const worstFirst = (order: Intl.Collator) => (a: Tile, b: Tile) =>
  rankOf(a.standing.tone) - rankOf(b.standing.tone) || order.compare(a.name, b.name)

/** The tiles in clusters, one per place at the level asked: the clusters
 * with the worst tiles first, and each cluster's tiles worst first. */
export function gridOf<P = unknown>(tiles: Tile<P>[], options: GridOptions = {}): Grid<P> {
  const levels = options.levels ?? []
  const at = levels.findIndex((l) => l.key === options.level)
  const level = levels[at === -1 ? 0 : at]?.key ?? null
  const deeper = levels[(at === -1 ? 0 : at) + 1]?.key ?? null
  const trail = options.within ?? []
  const place = (replica: string, level: string) => options.placeOf?.(replica, level) ?? null
  const shown = tiles.filter(
    (tile) =>
      (options.state == null || tile.standing.state === options.state) &&
      trail.every((c) => place(tile.replica, c.level)?.key === c.key),
  )

  const counts = zeros()
  const placed = new Map<string, Pick<Cluster<P>, 'key' | 'label' | 'tiles'>>()
  for (const tile of shown) {
    counts[tile.standing.tone] += 1
    const where = level == null ? null : place(tile.replica, level)
    const key = level == null ? '*' : (where?.key ?? '')
    let cluster = placed.get(key)
    if (!cluster) {
      cluster = { key, label: where?.label ?? (level == null ? '' : (options.nowhere ?? '')), tiles: [] }
      placed.set(key, cluster)
    }
    cluster.tiles.push(tile)
  }

  const order = collator(options.locale ?? 'en')
  const clusters: Cluster<P>[] = [...placed.values()].map((cluster) => ({
    ...cluster,
    tiles: cluster.tiles.sort(worstFirst(order)),
    ...standingOf(cluster.tiles),
  }))
  const sorted = clusters.sort(
    (a, b) =>
      // The replicas placed nowhere last, whatever they hold.
      Number(a.key === '') - Number(b.key === '') ||
      rankOf(a.worst) - rankOf(b.worst) ||
      b.trouble - a.trouble ||
      order.compare(a.label, b.label),
  )
  return { level, deeper, trail, clusters: sorted, total: shown.length, tones: counts }
}

/** Tiles a host's server placed: the place's key, `null` for those placed
 * nowhere, its label, its tiles, and what the host says of it besides. */
export interface Placed<P = unknown, C = unknown> {
  key: string | null
  label: string | null
  tiles: Tile<P>[]
  payload?: C
}

/** The clusters of tiles a host's server placed itself — by places the
 * page does not hold, or a page of them — in the order it gave them, each
 * tile in its own: what `gridOf` works out of every tile, of the tiles
 * placed. `nowhere` labels those placed nowhere. */
export function clustersFrom<P = unknown, C = unknown>(
  placed: Placed<P, C>[],
  options: { nowhere?: string } = {},
): Cluster<P, C>[] {
  return placed.map((place) => {
    const cluster: Cluster<P, C> = {
      key: place.key ?? '',
      label: place.label ?? options.nowhere ?? '',
      tiles: place.tiles,
      ...standingOf(place.tiles),
    }
    return place.payload === undefined ? cluster : { ...cluster, payload: place.payload }
  })
}

/** The trail one step down: into a cluster of the grid. */
export function into(grid: Grid, cluster: Cluster): Crumb[] {
  return grid.level == null || cluster.key === ''
    ? grid.trail
    : [...grid.trail, { level: grid.level, key: cluster.key, label: cluster.label }]
}

/** The level to cluster by once the trail is `trail`: the one under its
 * last place, or the first. */
export function levelUnder(levels: Level[], trail: Crumb[]): string | null {
  const last = trail.at(-1)
  if (!last) return levels[0]?.key ?? null
  const at = levels.findIndex((l) => l.key === last.level)
  return levels[at + 1]?.key ?? last.level
}
