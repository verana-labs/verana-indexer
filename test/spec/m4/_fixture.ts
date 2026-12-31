// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Shared set-up and checks of the delegation specs.
import '../m1b/_env'
import { it } from '@jest/globals'
import { M5A1_SERVED, withoutM6 } from '../../helper/m5a1_fields'
import { expectRegistryShape } from '../../helper/registry_shape'
import { at, expectOk, expectProblem, get, type Res } from '../m1b/_http'
import { DeFakeNode } from './_fake_node'
import { type Api, dbName, startApi, syncRecording } from './_harness'
import type { World } from './_model'
import { LiveNodeAnswers, NodeAnswers } from './_proxy'
import { type Dataset, LIVE_API } from './_recording'
import { worldOf } from './_worlds'

export { at, expectOk, expectProblem, get, type Res }

export interface Fx {
  ds: Dataset
  db: string
  api: Api
  node: DeFakeNode
  w: World
  proxy: NodeAnswers
}

// Every segment of the dataset in one database, and the API over it with a fake node behind it
export async function open(ds: Dataset, tag: string): Promise<Fx> {
  if (LIVE_API) {
    const w = worldOf(ds)
    const node = new DeFakeNode(w)
    const api: Api = { url: LIVE_API, wsUrl: LIVE_API.replace(/^http/, 'ws'), close: async () => {} }
    return { ds, db: '', api, node, w, proxy: new LiveNodeAnswers(w, process.env.IDX5_LIVE_NODE ?? '') }
  }
  const db = dbName(`${tag}_${ds.name}`)
  for (const f of ds.files) await syncRecording(db, f)
  const w = worldOf(ds)
  const node = new DeFakeNode(w)
  await node.start()
  const proxy = new NodeAnswers(w)
  node.proxy = proxy
  const api = await startApi(db, { proxy: node })
  return { ds, db, api, node, w, proxy }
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

export const enc = encodeURIComponent

// The cases that script the node (errors, silence, recorded calls) need the fake node: not run against a live one
export const itFake = LIVE_API ? it.skip : it

// A response object holds its registry fields and no later one; the objects M5a1 completes are held to M5a1
export function shape(object: string, body: unknown, optional: string[] = []): void {
  expectRegistryShape(object, withoutM6(object, body), {
    milestone: object in M5A1_SERVED ? 'M5a2' : 'M4',
    closed: true,
    optional,
  })
}

// Heights around the given ones inside [first, last]
export function around(w: World, heights: number[], extra: number[] = []): number[] {
  const set = new Set<number>(extra)
  for (const h of heights)
    for (const d of [-1, 0, 1]) if (h + d >= w.firstHeight && h + d <= w.lastHeight) set.add(h + d)
  return [...set].sort((a, b) => a - b)
}

// At most `n` heights of the list, evenly spread, edges kept
export function spread(heights: number[], n: number): number[] {
  if (heights.length <= n) return heights
  const out = new Set<number>([heights[0], heights[heights.length - 1]])
  for (let i = 1; i < n - 1; i++) out.add(heights[Math.floor((i * (heights.length - 1)) / (n - 1))])
  return [...out].sort((a, b) => a - b)
}

// The heights a method is read at: the edges, the segment starts and the blocks where delegation state changed
export function probeHeights(w: World, n = 14): number[] {
  const set = new Set<number>([w.firstHeight, w.lastHeight, ...w.segStarts, ...w.changeHeights])
  for (const s of w.segStarts) if (s > w.firstHeight) set.add(s - 1)
  const all = [...set].filter((h) => h >= w.firstHeight && h <= w.lastHeight).sort((a, b) => a - b)
  return spread(all, n)
}

// Pages of a list method until a short page
export async function pages(
  fx: Pick<Fx, 'api'>,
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
    const body = expectOk(await get(fx.api, `${path}?${q}`, headers))
    out.push(...body[field])
    if (body[field].length < limit) return out
    maxId = body[field][body[field].length - 1].id
  }
}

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

// Rows in the order of their ids. Rows a genesis seeds come in no stated order: inside one height they are sorted by
// key, ahead of the rows the events create. The same normalization is applied to the rows of a response and of the model.
export function canon<T>(rows: T[], height: (r: T) => number, genesis: (r: T) => boolean, key: (r: T) => string): T[] {
  return rows
    .map((r, i) => ({ r, i }))
    .sort((a, b) => {
      const dh = height(a.r) - height(b.r)
      if (dh !== 0) return dh
      const ga = genesis(a.r)
      const gb = genesis(b.r)
      if (ga !== gb) return ga ? -1 : 1
      if (ga && gb) {
        const ka = key(a.r)
        const kb = key(b.r)
        if (ka !== kb) return ka < kb ? -1 : 1
      }
      return a.i - b.i
    })
    .map((x) => x.r)
}

// The VS entries of the corporation module at a height (the VS list), for the fields the fee grants derive from
const vsCache = new WeakMap<Fx, Map<number, any[]>>()
export async function vsEntries(fx: Fx, h: number): Promise<any[]> {
  let cache = vsCache.get(fx)
  if (!cache) {
    cache = new Map()
    vsCache.set(fx, cache)
  }
  const hit = cache.get(h)
  if (hit) return hit
  const rows = await pages(fx, '/v5/verifiable-service/list', 'verifiable_services', '', at(h))
  cache.set(h, rows)
  return rows
}

// vs_ids of a VS_ACCOUNT grant: the grantor's entries with that vs_account and a fee_spend_limit, by id
export const vsIdsOf = (entries: any[], grantor: string, grantee: string): string[] =>
  entries
    .filter((v) => v.corporation_id === grantor && v.vs_account === grantee && v.fee_spend_limit.length > 0)
    .map((v) => v.id)
    .sort((a, b) => Number(a) - Number(b))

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
