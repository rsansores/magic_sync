import { effectScope, ref } from 'vue'
import { describe, expect, it } from 'vitest'
import overview from '../core/contract/fixtures/overview.js'
import states from '../core/contract/fixtures/states.js'
import wishes from '../core/contract/fixtures/wishes.js'
import rows from '../core/contract/fixtures/rows.js'
import type { Standing, Tally } from '../core/standing.js'
import type { Translate } from '../core/i18n.js'
import { useRowPlaces } from './useRowPlaces.js'
import { useSyncDashboard, type SyncDashboardOptions } from './useSyncDashboard.js'
import { useWishes } from './useWishes.js'

const id = (n: number) => `00000000-0000-7000-8000-${String(n).padStart(12, '0')}`

const inScope = <T>(run: () => T): T => {
  const scope = effectScope()
  const result = scope.run(run)!
  scope.stop()
  return result
}
const dashboard = (options: Partial<SyncDashboardOptions>) =>
  inScope(() => {
    const d = useSyncDashboard({ overview, states, locale: 'en', ...options })
    return {
      tiles: d.tiles.value,
      tally: d.tally.value,
      attention: d.attention.value,
      banner: d.banner.value,
    }
  })

// What a host's server judged of its replicas, weighing what only it knows.
const offline: Standing = { state: 'offline', tone: 'off', label: 'Offline' }
const awaitingFix: Standing = { state: 'awaiting_fix', tone: 'attention', label: 'Awaiting a fix' }

describe('standings the host’s server judged', () => {
  it('place a replica where the server says, and the rest where the engine says', () => {
    const engine = dashboard({})
    const judged = dashboard({ standings: () => ({ [id(4)]: offline }) })
    const tile = (tiles: typeof engine.tiles, n: number) => tiles.find((t) => t.replica === id(n))!.standing
    expect(tile(judged.tiles, 4)).toEqual(offline)
    expect(tile(engine.tiles, 4)).not.toEqual(offline)
    for (const n of [1, 2, 5, 6]) expect(tile(judged.tiles, n)).toEqual(tile(engine.tiles, n))
  })

  it('are asked of a function too, which may answer nothing', () => {
    const asked: string[] = []
    const judged = dashboard({
      standings: () => (replica: string) => {
        asked.push(replica)
        return replica === id(1) ? awaitingFix : null
      },
    })
    expect(judged.tiles.find((t) => t.replica === id(1))!.standing).toEqual(awaitingFix)
    expect(asked).toContain(id(1))
    expect(judged.tiles.find((t) => t.replica === id(6))!.standing.state).toBe('synced')
  })

  it('come ahead of the host’s own combination of the engine’s state', () => {
    const judged = dashboard({
      standings: () => ({ [id(4)]: offline }),
      combine: () => (): Standing => ({ state: 'combined', tone: 'moving', label: 'Combined' }),
    })
    expect(judged.tiles.find((t) => t.replica === id(4))!.standing).toEqual(offline)
    expect(judged.tiles.find((t) => t.replica === id(6))!.standing.state).toBe('combined')
  })
})

describe('counts the host’s server counted', () => {
  it('are the counters, worst first, whatever the page holds', () => {
    const counts: Tally[] = [
      { state: 'synced', tone: 'ok', label: 'Synced', n: 400 },
      { state: 'offline', tone: 'off', label: 'Offline', n: 3 },
      { state: 'awaiting_fix', tone: 'attention', label: 'Awaiting a fix', n: 2 },
    ]
    expect(dashboard({ counts }).tally.map((x) => [x.state, x.n])).toEqual([
      ['awaiting_fix', 2],
      ['offline', 3],
      ['synced', 400],
    ])
  })

  it('leave the engine’s counts when not given', () => {
    const counted = dashboard({ counts: null }).tally
    expect(counted.reduce((sum, x) => sum + x.n, 0)).toBe(states.replicas.length)
  })
})

describe('the host’s translator and formatters', () => {
  const said: [string, unknown][] = []
  const translate: Translate = (key, params) => {
    said.push([key, params])
    return `«${key}»`
  }

  it('say every sentence of the dashboard, with the parameters raw', () => {
    const d = dashboard({ translate: () => translate })
    expect(d.banner?.title).toMatch(/^«.+»$/)
    expect(d.attention.length).toBeGreaterThan(0)
    expect(d.attention.every((a) => /«.+»/.test(a.line ?? ''))).toBe(true)
    expect(said.some(([, params]) => params && typeof Object.values(params)[0] === 'number')).toBe(true)
  })

  it('say how long ago, in place of the dashboard’s Intl', () => {
    const d = dashboard({
      formats: { since: () => 'a while ago', until: () => 'soon', lasting: () => 'long' },
    })
    const sentences = d.attention.map((a) => a.line).join(' ')
    expect(sentences).toContain('a while ago')
    expect(sentences).not.toMatch(/\bago\b(?<!a while ago)/)
  })

  it('say the wishes and the places of a row', () => {
    const wishRows = inScope(() => useWishes({ wishes, translate: () => translate }).rows.value)
    expect(wishRows.length).toBeGreaterThan(0)
    expect(wishRows.every((w) => w.label.startsWith('«'))).toBe(true)
    const places = inScope(() => useRowPlaces({ places: rows[0]!, translate: () => translate }).rows.value)
    expect(places.length).toBeGreaterThan(0)
    expect(places.every((p) => p.label.startsWith('«'))).toBe(true)
  })

  it('are refused bare, which would be called as a getter', () => {
    const bare: SyncDashboardOptions = {
      overview,
      // @ts-expect-error A translator is passed as a getter or a ref.
      translate,
      // @ts-expect-error Standings are passed as a getter or a ref.
      standings: (): Standing | null => null,
    }
    const reffed: SyncDashboardOptions = { overview, translate: ref(translate), standings: ref({}) }
    expect([bare, reffed]).toHaveLength(2)
  })
})
