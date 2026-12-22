// The dashboard without its looks: what to show, and how to say it. The
// ready-made `SyncDashboard` is one layout over it; a host with its own
// design system calls it in its own component and draws the same answers
// with the sentence functions of `magic_sync_dashboard/core`, given `speech`.
//
// It reads nothing itself: the host fetches the engine's answers (from its
// own handlers, behind its own auth) and passes them in.

import { computed, toValue, type MaybeRefOrGetter } from 'vue'
import type { RefOrGetter } from './options.js'
import type { Listing, Overview, Progress, ReplicaState, States } from '../core/contract/types.js'
import {
  bannerOf,
  describeHeard,
  engineTableLabel,
  mismatchOf,
  type Formats,
  type Speech,
} from '../core/describe.js'
import { pageOf, progressOf, readsContract, selectedRow, summarize, type ReplicaRow } from '../core/derive.js'
import { downOf, fleetOf, totalsOf, upOf, type GroupOf } from '../core/flow.js'
import { gridOf, tilesOf, type Crumb, type GridOptions, type Level, type Tile } from '../core/grid.js'
import type { Messages, Translate } from '../core/i18n.js'
import {
  attentionOf,
  checksOf,
  countersOf,
  standingOf,
  rankOf,
  type Combine,
  type HostChecks,
  type Standing,
  type Tally,
} from '../core/standing.js'
import { useServerClock } from './clock.js'
import { useDashboardI18n } from './i18n.js'

/** A name for each id: a map, or a function the host answers. */
export type Names = Record<string, string> | ((key: string) => string | undefined)

/** Where each replica stands, as the host's server judged it: a map by id,
 * or a function the host answers. */
export type Standings = Record<string, Standing> | ((replica: string) => Standing | null | undefined)

export interface SyncDashboardOptions {
  /** `Engine::overview`, as the host's handler answered it; `null` while loading. */
  overview: MaybeRefOrGetter<Overview | null | undefined>
  /** `Engine::listing` for `filter`, when the host pages through the replicas. */
  listing?: MaybeRefOrGetter<Listing | null | undefined>
  /** The engine's state the replicas are listed in; every state when `null`. */
  filter?: MaybeRefOrGetter<ReplicaState | null | undefined>
  /** The state the tiles and the replicas that need attention are narrowed
   * to, the engine's word or one of `combine`'s; `filter` when not given. */
  state?: MaybeRefOrGetter<string | null | undefined>
  /** The replica being looked at, and `Engine::progress` for it. */
  selected?: MaybeRefOrGetter<string | null | undefined>
  progress?: MaybeRefOrGetter<Progress | null | undefined>
  /** `Engine::listing` over the selected replica alone
   * (`Scope::Replicas(&[selected])`): its row, wherever it is in the fleet.
   * Without it, the row is looked for in the page and the overview's worst. */
  replica?: MaybeRefOrGetter<Listing | null | undefined>
  /** The host's names for its replicas. */
  names?: MaybeRefOrGetter<Names | undefined>
  /** The host's names for the tables. */
  labels?: MaybeRefOrGetter<Names | undefined>
  /** Force a locale ('en', 'es'); the host's vue-i18n locale otherwise. */
  locale?: MaybeRefOrGetter<string | undefined>
  /** Messages to add or override, per locale. */
  messages?: MaybeRefOrGetter<Messages | undefined>
  /** The host's translator, saying every message in place of the
   * dashboard's own: given its keys and their parameters, raw — a count as
   * a number, for the host to write and pick the plural of. A getter of it
   * (`() => t`), or a ref: a bare function is refused. */
  translate?: RefOrGetter<Translate>
  /** The host's ways of saying a time, in place of the dashboard's `Intl`. */
  formats?: MaybeRefOrGetter<Formats | undefined>
  /** How long a replica may leave what it was sent unconfirmed before it is
   * "not answering", in ms. Default 15 minutes. */
  unansweringAfter?: MaybeRefOrGetter<number | undefined>
  /** How long a change may wait to be sent before the page asks for
   * attention, in ms. Default 15 minutes, the server's own alarm. */
  stuckAfter?: MaybeRefOrGetter<number | undefined>
  /** `Engine::states`: every replica's state, for the tiles. Without it the
   * tiles are the overview's worst. */
  states?: MaybeRefOrGetter<States | null | undefined>
  /** The levels the host places its replicas at, the widest first, and
   * where each replica is at one: the tiles gather in a cluster per place.
   * Without them, one cluster of every tile. */
  levels?: MaybeRefOrGetter<Level[] | undefined>
  placeOf?: MaybeRefOrGetter<GridOptions['placeOf']>
  /** The level the tiles are clustered by, and the places they are narrowed to. */
  level?: MaybeRefOrGetter<string | null | undefined>
  within?: MaybeRefOrGetter<Crumb[] | undefined>
  /** The group the host gathers each table in; a group per table otherwise. */
  group?: MaybeRefOrGetter<GroupOf | undefined>
  /** The checks the host knows of a replica, read before the engine's own. */
  checks?: MaybeRefOrGetter<HostChecks | undefined>
  /** A state of the host's own from the engine's and the host's checks.
   * The counters count the host's states only with `states`, which has every
   * replica; without it, they are the engine's counts. */
  combine?: MaybeRefOrGetter<Combine | undefined>
  /** Where each replica stands, as the host's server judged it — weighing
   * what only it knows, over every replica, not the page's — ahead of
   * `combine` and the engine's state. A replica it does not answer for
   * stands where those say. A getter of them, or a ref: a bare function is
   * refused. */
  standings?: RefOrGetter<Standings>
  /** How many replicas stand in each state, as the host's server counted
   * them over every replica: the counters, in place of what the page can
   * count. */
  counts?: MaybeRefOrGetter<Tally[] | null | undefined>
}

export const lookup = (names: Names | undefined, key: string) =>
  typeof names === 'function' ? names(key) : names?.[key]

export function useSyncDashboard(options: SyncDashboardOptions) {
  const { t, locale } = useDashboardI18n(
    () => toValue(options.locale),
    () => toValue(options.messages),
    () => toValue(options.translate),
  )
  const answer = () => toValue(options.overview)
  const now = useServerClock(answer)

  /** Why the answer cannot be shown, when it cannot. */
  const error = computed(() => {
    const overview = answer()
    if (!overview) return null
    return mismatchOf(overview, t) ?? (now.value == null ? t('contract.unreadable') : null)
  })
  const derive = computed(() =>
    now.value == null
      ? null
      : {
          name: (replica: string) => lookup(toValue(options.names), replica),
          label: (table: string) => lookup(toValue(options.labels), table) ?? engineTableLabel(table, t),
          now: now.value,
          unansweringAfter: toValue(options.unansweringAfter),
          stuckAfter: toValue(options.stuckAfter),
        },
  )
  const speech = computed<Speech | null>(() =>
    now.value == null ? null : { ...toValue(options.formats), t, locale: locale.value, now: now.value },
  )

  const summary = computed(() => {
    const overview = answer()
    return overview && derive.value && !error.value ? summarize(overview, derive.value) : null
  })
  const page = computed(() => {
    const overview = answer()
    return overview && derive.value && !error.value
      ? pageOf(overview, toValue(options.listing), toValue(options.filter) ?? null, derive.value)
      : null
  })
  const progress = computed(() => {
    const answer = toValue(options.progress)
    const selected = toValue(options.selected)
    const mine = answer && readsContract(answer) ? answer.replicas.find((p) => p.replica === selected) : null
    return mine ? progressOf(mine, { label: derive.value?.label }) : null
  })
  const banner = computed(() =>
    summary.value && speech.value ? bannerOf(summary.value, speech.value) : null,
  )

  const hostChecks = (replica: string) => toValue(options.checks)?.(replica) ?? []
  const judged = (replica: string) => {
    const standings = toValue(options.standings)
    return (typeof standings === 'function' ? standings(replica) : standings?.[replica]) ?? null
  }
  const standing = (replica: string, state: string) =>
    judged(replica) ?? standingOf(state, hostChecks(replica), t, toValue(options.combine))

  /** Every replica as a tile, of `Engine::states`; `null` without it. */
  const fleet = computed((): Tile[] | null => {
    const states = toValue(options.states)
    if (!summary.value || !derive.value || !states || !readsContract(states)) return null
    return tilesOf(states, t, { name: derive.value.name, standing })
  })
  /** The tiles: every replica, else the overview's worst. */
  const tiles = computed((): Tile[] => {
    if (fleet.value) return fleet.value
    if (!summary.value) return []
    return summary.value.worst.map((r) => ({
      replica: r.id,
      name: r.name,
      audience: r.audience,
      standing: standing(r.id, r.state),
    }))
  })
  /** The state the tiles and the replicas that need attention are narrowed to. */
  const shown = () => toValue(options.state) ?? toValue(options.filter) ?? null
  /** The tiles in clusters, narrowed to the state shown. */
  const grid = computed(() =>
    gridOf(tiles.value, {
      levels: toValue(options.levels),
      placeOf: toValue(options.placeOf),
      level: toValue(options.level),
      within: toValue(options.within),
      state: shown(),
      nowhere: t('grid.nowhere'),
      locale: locale.value,
    }),
  )
  /** How many stand in each state, worst first: the host's server's counts
   * when it passed them, else of every replica when it passed `states`, else
   * the engine's counts. */
  const tally = computed((): Tally[] => {
    const s = summary.value
    if (!s) return []
    const counted = toValue(options.counts)
    if (counted) return [...counted].sort((a, b) => rankOf(a.tone) - rankOf(b.tone))
    return countersOf(s.counts, fleet.value?.map((x) => x.standing) ?? null, t)
  })
  const rowStanding = (r: ReplicaRow) => standing(r.id, r.state)
  /** The replicas not settled, worst first, a sentence each, of the state
   * shown when one is: every one of `states` when the host passed it (the
   * sentence of each the page and the overview hold a row of), else the
   * page's. */
  const attention = computed(() => {
    if (!page.value || !speech.value || !summary.value) return []
    const rows = fleet.value ? [...summary.value.worst, ...page.value.rows] : page.value.rows
    return attentionOf(rows, speech.value, { standing: rowStanding, state: shown(), fleet: fleet.value })
  })
  /** The tables over the fleet, the settled folded. */
  const tables = computed(() =>
    summary.value ? fleetOf(summary.value.tables, toValue(options.group)) : null,
  )

  /** The replica looked at: where it stands, its checks, its tables both ways. */
  const detail = computed(() => {
    const id = toValue(options.selected)
    const sp = speech.value
    if (id == null || !sp || !derive.value) return null
    const row = selectedRow(
      id,
      toValue(options.replica),
      [...(page.value?.rows ?? []), ...(summary.value?.worst ?? [])],
      derive.value,
    )
    if (!row) return null
    const group = toValue(options.group)
    const down = progress.value ? downOf(progress.value.tables, group) : null
    const up = upOf(row, { label: derive.value.label }, group)
    return {
      row,
      standing: rowStanding(row),
      checks: checksOf(row, sp, toValue(options.checks)),
      heard: describeHeard(row, up, sp),
      totals: totalsOf(row, down),
      down,
      up,
      problems: summary.value?.problems.filter((p) => p.replica === id) ?? [],
    }
  })

  return {
    summary,
    page,
    progress,
    banner,
    error,
    speech,
    t,
    locale,
    now,
    fleet,
    tiles,
    grid,
    tally,
    attention,
    tables,
    detail,
  }
}

export type SyncDashboard = ReturnType<typeof useSyncDashboard>
