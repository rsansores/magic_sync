import { describe, expect, it } from 'vitest'
import type { ReplicaOverview } from './contract/types.js'
import overview from './contract/fixtures/overview.js'
import { summarize, type Problem } from './derive.js'
import { describeFlow, describeProblem, upChips, type Formats, type Speech } from './describe.js'
import type { UpFlow } from './flow.js'
import { translator, type Translate } from './i18n.js'
import { lineOf, syncCheck } from './standing.js'
import { parseTimestamp } from './time.js'

// A host that says times and every message through its own i18n: the
// sentence functions hand it the moments and the keys, and write nothing
// of their own.

const AT = parseTimestamp(overview.now)!
const MINUTE = 60_000
const at = (ms: number) => new Date(AT - ms).toISOString()

/** The host's ways of saying a time: what each was asked, said back. */
const formats: Formats = {
  since: (moment, now) => `${(now - moment) / MINUTE} min ago`,
  until: (moment, now) => `in ${(moment - now) / MINUTE} min`,
  lasting: (ms) => `${ms / MINUTE} min`,
}
/** The host's translator: the key and its parameters, raw. */
const hostT: Translate = (key, params) => `${key}${params ? ' ' + JSON.stringify(params) : ''}`

const speech = (over: Partial<Speech> = {}): Speech => ({
  t: translator('en'),
  locale: 'en',
  now: AT,
  ...over,
})

const synced = overview.replicas.first.find((r) => r.state === 'synced')!
const rowOf = (r: Partial<ReplicaOverview>) =>
  summarize({ ...overview, replicas: { total: 1, first: [{ ...synced, ...r }] } }, { now: AT }).worst[0]!

describe('a host’s ways of saying a time', () => {
  it('say every moment past, to come, and every span', () => {
    const s = speech(formats)
    expect(lineOf(rowOf({ last_heard_at: at(3 * MINUTE) }), s)).toBe('Last heard 3 min ago')
    const unreachable = rowOf({ state: 'unreachable', retry_at: new Date(AT + 2 * MINUTE).toISOString() })
    expect(lineOf(unreachable, s)).toBe('Cannot be reached · tried again in 2 min')
    expect(syncCheck(unreachable, s).line).toBe('Cannot be reached · tried again in 2 min')
    const silent = rowOf({ state: 'silent', last_heard_at: at(6 * MINUTE) })
    expect(syncCheck(silent, s).line).toBe('Has said nothing for 6 min')
  })

  it('say when a table last reached the server and how long its oldest row waits', () => {
    const table = {
      table: 'receipts',
      label: 'Receipts',
      unsent: 2,
      unfiled: 0,
      setAside: 0,
      oldestAt: AT - 4 * MINUTE,
      lastFiledAt: AT - MINUTE,
      flow: 'live',
    } as UpFlow
    const s = speech(formats)
    expect(describeFlow(table, s)).toBe('Live · last 1 min ago')
    expect(upChips(table, s).map((c) => c.text)).toEqual(['2 to send', 'oldest 4 min'])
  })

  it('say a problem’s age and its next try', () => {
    const problem = {
      kind: 'unreachable',
      since: AT - 5 * MINUTE,
      attempts: 3,
      retryAt: AT + MINUTE,
      replica: 'r',
      replicaName: 'Register 7',
      tableLabel: null,
      key: null,
      reason: null,
    } as unknown as Problem
    expect(describeProblem(problem, speech(formats)).facts).toEqual([
      'First seen 5 min ago.',
      '3 attempts.',
      'Tried again in 1 min.',
    ])
  })

  it('are the dashboard’s own when the host gives none, one by one', () => {
    const row = rowOf({ last_heard_at: at(3 * MINUTE) })
    expect(lineOf(row, speech())).toBe('Last heard 3 min. ago')
    expect(lineOf(row, speech({ until: formats.until }))).toBe('Last heard 3 min. ago')
  })

  it('reach a host’s translator raw: a count a number, a time as the host said it', () => {
    const s = speech({ ...formats, t: hostT })
    expect(lineOf(rowOf({ state: 'awaiting_fix', unfiled: 4, awaiting_fix: 4 }), s)).toBe(
      'line.unfiled {"n":4}',
    )
    expect(lineOf(rowOf({ last_heard_at: at(3 * MINUTE) }), s)).toBe('line.heard {"since":"3 min ago"}')
  })
})
