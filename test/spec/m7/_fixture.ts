// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Shared set-up and checks of the statistics specs.
import '../m1b/_env'
import { afterAll, beforeAll, describe, it } from '@jest/globals'
import { expectRegistryShape } from '../../helper/registry_shape'
import { at, expectOk, expectProblem, get, type Res } from '../m1b/_http'
import { M2FakeNode } from '../m2/_fake_node'
import { type Api, dbName, startApi, syncRecording } from './_harness'
import {
  bucketStart,
  type Dataset,
  type Granularity,
  type Kind,
  kindOf,
  oracleOf,
  renderNs,
  type StatsOracle,
} from './_recording'

export { at, expectOk, expectProblem, get, M2FakeNode, type Res }

export interface Fx {
  ds: Dataset
  db: string
  api: Api
  node: M2FakeNode
  o: StatsOracle
}

// Every segment of the dataset in one database, and the API over it with a fake node behind it
export async function open(ds: Dataset, tag: string): Promise<Fx> {
  const db = dbName(`${tag}_${ds.name}`)
  for (const f of ds.files) await syncRecording(db, f)
  const node = await new M2FakeNode().start()
  const api = await startApi(db, { proxy: node })
  return { ds, db, api, node, o: oracleOf(ds.name, ds.files) }
}

export async function close(fx: Fx | undefined): Promise<void> {
  await fx?.api.close()
  await fx?.node.stop()
}

export const getAt = (fx: Pick<Fx, 'api'>, path: string, h?: number): Promise<Res> =>
  get(fx.api, path, h === undefined ? {} : at(h))

// Spec-derived patterns: counters are JSON numbers, trust unit sums are 18-digit decimal strings (deltas signed)
export const RE = {
  id: /^[1-9][0-9]*$/,
  dec18: /^[0-9]+\.[0-9]{18}$/,
  sdec18: /^-?[0-9]+\.[0-9]{18}$/,
  wholeSecond: /^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$/,
  time: /^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{3}|\.[0-9]{6}|\.[0-9]{9})?Z$/,
}

export const enc = encodeURIComponent

// A response object holds the registry fields of the statistics methods and nothing else
export function shape(object: string, body: unknown, optional: string[] = []): void {
  expectRegistryShape(object, body, { milestone: 'M7', closed: true, optional })
}

export function statsQuery(ek: string, g: Granularity, start: bigint): string {
  const kind = kindOf(ek)
  const id = ek === 'GLOBAL' ? '' : `&entity_id=${ek.split(':')[1]}`
  return `granularity=${g}&timestamp=${enc(renderNs(start))}&entity_type=${kind}${id}`
}

export const entityQuery = (ek: string): string =>
  ek === 'GLOBAL' ? 'entity_type=GLOBAL' : `entity_type=${kindOf(ek)}&entity_id=${ek.split(':')[1]}`

// At most `n` values of the list, evenly spread, edges kept
export function spread<T>(xs: T[], n: number): T[] {
  if (xs.length <= n) return xs
  const out = new Set<T>([xs[0], xs[xs.length - 1]])
  for (let i = 1; i < n - 1; i++) out.add(xs[Math.floor((i * (xs.length - 1)) / (n - 1))])
  return [...out]
}

// Deterministic pseudo-random picks, so a failing height can be replayed
export function pick<T>(xs: T[], n: number, seed = 7): T[] {
  if (xs.length <= n) return xs
  let s = seed
  const out = new Set<T>()
  while (out.size < n) {
    s = (s * 1103515245 + 12345) % 2147483648
    out.add(xs[s % xs.length])
  }
  return [...out]
}

// Heights worth asking at: the edges, the segment starts and their predecessors, the blocks that change the network
// totals, the blocks around an hour or day crossing, and the middle of the buckets that hold several changes
export function interestingHeights(o: StatsOracle, n = 16): number[] {
  const all = o.heights()
  const set = new Set<number>([o.initialHeight, o.lastHeight])
  for (const s of o.segStarts) {
    set.add(s)
    if (s - 1 >= o.initialHeight) set.add(s - 1)
  }
  const crossing: number[] = []
  for (const h of all.slice(1)) {
    const a = o.timeAt(h - 1)
    const b = o.timeAt(h)
    if (bucketStart('HOUR', a) !== bucketStart('HOUR', b)) crossing.push(h - 1, h)
  }
  for (const h of spread(crossing, 4)) set.add(h)
  const global = (o.series.get('GLOBAL') ?? []).map((p) => p.h)
  for (const h of spread(global, Math.max(2, n - set.size))) set.add(h)
  for (const row of o.rowsAt('GLOBAL', 'HOUR', o.lastHeight)) {
    if (row.lastHeight - row.firstHeight >= 2) {
      set.add(row.firstHeight + 1)
      break
    }
  }
  return [...set].filter((h) => h >= o.initialHeight && h <= o.lastHeight).sort((a, b) => a - b)
}

// Entities of a kind that the oracle knows at the last height, a spread of at most `n`
export function entitiesOf(o: StatsOracle, kind: Kind, n: number): string[] {
  const ids = o
    .idsOf(kind)
    .map(Number)
    .sort((a, b) => a - b)
  return spread(ids, n).map((id) => `${kind}:${id}`)
}

// Entities with the richest history first: most change points, then lowest id
export function busiest(o: StatsOracle, kind: Kind, n: number): string[] {
  return o
    .idsOf(kind)
    .map((id) => `${kind}:${id}`)
    .sort(
      (a, b) =>
        (o.series.get(b)?.length ?? 0) - (o.series.get(a)?.length ?? 0) ||
        Number(a.split(':')[1]) - Number(b.split(':')[1])
    )
    .slice(0, n)
}

export const ENTITY_KINDS: Kind[] = [
  'GLOBAL',
  'ECOSYSTEM',
  'CREDENTIAL_SCHEMA',
  'ACCREDITATION',
  'CORPORATION',
  'VERIFIABLE_SERVICE',
]

export const keysOf = (o: StatsOracle, kind: Kind, n: number): string[] =>
  kind === 'GLOBAL'
    ? ['GLOBAL']
    : [...new Set([...busiest(o, kind, Math.ceil(n / 2)), ...entitiesOf(o, kind, Math.ceil(n / 2))])]

// Strips the row id of a stats entry, which the oracle does not assign
export const withoutId = ({ id: _id, ...rest }: any): any => rest

// One describe per dataset, with the database synced and the API started once for the suite that `register` adds
export function eachDataset(tag: string, list: Dataset[], register: (fx: () => Fx) => void): void {
  if (list.length === 0) it.skip('no dataset', () => undefined)
  for (const ds of list) {
    describe(ds.name, () => {
      let fx: Fx
      beforeAll(async () => {
        fx = await open(ds, tag)
      }, 900_000)
      afterAll(async () => {
        await close(fx)
      })
      register(() => fx)
    })
  }
}
