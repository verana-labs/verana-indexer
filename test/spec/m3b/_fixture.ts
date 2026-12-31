// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Shared set-up and checks of the M3b specs.
import '../m1b/_env'
import { it } from '@jest/globals'
import { withoutM5a1 } from '../../helper/m5a1_fields'
import { expectRegistryShape, type FieldRegistry, loadFieldRegistry } from '../../helper/registry_shape'
import { FakeNode } from '../m1b/_fake_node'
import { at, expectOk, expectProblem, get, type Res } from '../m1b/_http'
import { loadRecording, type Recording } from '../m1b/_recording'
import { type Api, dbName, startApi, syncRecording } from './_harness'
import type { World } from './_model'
import { type Dataset, LIVE_API } from './_recording'
import { worldOf } from './_worlds'

export { at, expectOk, expectProblem, FakeNode, get, type Res }

export interface Fx {
  ds: Dataset
  db: string
  api: Api
  node: FakeNode
  w: World
  // M1b readers of the same segments (the generic item checks)
  recs: Recording[]
}

// Every segment of the dataset in one database, and the API over it with a fake node behind it
export async function open(ds: Dataset, tag: string): Promise<Fx> {
  if (LIVE_API) {
    const node = new FakeNode()
    const api: Api = { url: LIVE_API, wsUrl: LIVE_API.replace(/^http/, 'ws'), close: async () => {} }
    return { ds, db: '', api, node, w: worldOf(ds), recs: ds.files.map((f) => loadRecording(f)) }
  }
  const db = dbName(`${tag}_${ds.name}`)
  for (const f of ds.files) await syncRecording(db, f)
  const node = await new FakeNode().start()
  const api = await startApi(db, { proxy: node })
  return { ds, db, api, node, w: worldOf(ds), recs: ds.files.map((f) => loadRecording(f)) }
}

export async function close(fx: Fx | undefined): Promise<void> {
  await fx?.api.close()
  if (!LIVE_API) await fx?.node.stop()
}

export const getAt = (fx: Pick<Fx, 'api'>, path: string, h?: number): Promise<Res> =>
  get(fx.api, path, h === undefined ? {} : at(h))

// A method that answers: a suite over a missing route must be red, whatever the 404 cases say
export async function alive(fx: Pick<Fx, 'api'>, path: string): Promise<void> {
  expectOk(await getAt(fx, path))
}

export const J = (v: unknown): string => JSON.stringify(v)

// The registry as the M3b suite reads it: ruling A1 moves the Ecosystem gf fields to M3b, A7 keeps the bar fields of
// Check Acceptance for M5a2, and the document rows of a version are checked by hand (documents is an array)
let registry: FieldRegistry | null = null
export function m3bRegistry(): FieldRegistry {
  if (registry) return registry
  const later = new Set([
    'CheckAcceptance.barred_in_ecosystem',
    'CheckAcceptance.may_act',
    'EcosystemParticipant.acceptance',
  ])
  const toM3b = new Set([
    'Ecosystem.acceptances',
    'Ecosystem.versions',
    'Ecosystem.active_version',
    'Ecosystem.acceptance_deadline',
  ])
  registry = new Map()
  for (const [object, rows] of loadFieldRegistry()) {
    registry.set(
      object,
      rows
        .filter((r) => !(object === 'GovernanceFrameworkVersion' && r.field.startsWith('documents.')))
        .map((r) => ({
          ...r,
          owner: later.has(`${object}.${r.field}`) ? 'M5a2' : toM3b.has(`${object}.${r.field}`) ? 'M3b' : r.owner,
        }))
    )
  }
  return registry
}

export function shape(object: string, body: unknown): void {
  expectRegistryShape(object, withoutM5a1(object, body), { milestone: 'M3b', closed: true, registry: m3bRegistry() })
}

export const DOC_KEYS = ['created', 'creation_fee', 'digest_sri', 'gfv_id', 'id', 'language', 'modified', 'url']

// A GovernanceFrameworkVersion: the registry fields of M3b, the nested documents, no field of a later milestone
export function shapeVersion(v: any): void {
  shape('GovernanceFrameworkVersion', v)
  expect(Array.isArray(v.documents)).toBe(true)
  for (const d of v.documents) expect(Object.keys(d).sort()).toEqual(DOC_KEYS)
}

// Heights around the given ones inside [first, last]
export function around(w: World, heights: number[], extra: number[] = []): number[] {
  const set = new Set<number>(extra)
  for (const h of heights)
    for (const d of [-1, 0, 1]) if (h + d >= w.firstHeight && h + d <= w.lastHeight) set.add(h + d)
  return [...set].sort((a, b) => a - b)
}

// The distinct heights at which the state changed, plus the first and last heights and the segment edges
export function interesting(w: World): number[] {
  const set = new Set<number>([w.firstHeight, w.lastHeight, ...w.segStarts, ...w.changeHeights])
  return [...set].filter((h) => h >= w.firstHeight && h <= w.lastHeight).sort((a, b) => a - b)
}

// At most `n` heights of the list, evenly spread, edges kept
export function spread(heights: number[], n: number): number[] {
  if (heights.length <= n) return heights
  const out = new Set<number>([heights[0], heights[heights.length - 1]])
  for (let i = 1; i < n - 1; i++) out.add(heights[Math.floor((i * (heights.length - 1)) / (n - 1))])
  return [...out].sort((a, b) => a - b)
}

export const sortedNum = (a: string[]): string[] => [...a].sort((x, y) => Number(x) - Number(y))

// Pages of a list method until a short page
export async function pages(
  api: Pick<Api, 'url'>,
  path: string,
  field: string,
  query = '',
  headers: Record<string, string> = {},
  limit = 1024
): Promise<any[]> {
  const out: any[] = []
  let maxId: string | null = null
  for (;;) {
    const q = [query, `limit=${limit}`, maxId ? `max_id=${maxId}` : ''].filter(Boolean).join('&')
    const body = expectOk(await get(api, `${path}?${q}`, headers))
    out.push(...body[field])
    if (body[field].length < limit) return out
    maxId = body[field][body[field].length - 1].id
  }
}

// Response times of the gf objects are whole seconds (spec L49); `modified` of a document may carry a fraction
export const WHOLE_TIME = /^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$/

// Every item of a block through List Changes (QRY-5), paged on id
const blockCache = new WeakMap<Fx, Map<number, any[]>>()
export async function blockItems(fx: Fx, h: number): Promise<any[]> {
  let cache = blockCache.get(fx)
  if (!cache) {
    cache = new Map()
    blockCache.set(fx, cache)
  }
  const hit = cache.get(h)
  if (hit) return hit
  const out: any[] = []
  let min = 0n
  for (;;) {
    const body = expectOk(await get(fx.api, `/v5/indexer/changes?limit=1024${min > 0n ? `&min_id=${min}` : ''}`, at(h)))
    out.push(...body.activity)
    if (body.activity.length < 1024) break
    min = BigInt(body.activity[body.activity.length - 1].id) + 1n
  }
  cache.set(h, out)
  return out
}

// it.each over rows: an empty table fails unless the caller states why the dataset may have none
export const eachOf = (
  rows: readonly (readonly any[])[],
  mayBeEmpty?: string
): ((name: string, fn: (...args: any[]) => unknown, timeout?: number) => void) => {
  if (rows.length > 0) return it.each(rows as any[][]) as any
  if (mayBeEmpty) return ((name: string) => it.skip(`${name} (no rows: ${mayBeEmpty})`, () => undefined)) as any
  return ((name: string) =>
    it(name, () => {
      throw new Error('the table is empty: pass the reason the dataset may have no rows')
    })) as any
}

// The reason a dataset may hold no rows of a table, when it is one of `names`
export const emptyIn = (ds: { name: string }, names: string[], why: string): string | undefined =>
  names.includes(ds.name) ? why : undefined
