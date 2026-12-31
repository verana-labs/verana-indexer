// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Shared set-up and checks of the specs.
import '../m1b/_env'
import { withoutM6 } from '../../helper/m5a1_fields'
import { expectRegistryShape } from '../../helper/registry_shape'
import { at, expectOk, expectProblem, get, type Res } from '../m1b/_http'
import { M2FakeNode } from '../m2/_fake_node'
import { type Api, dbName, startApi, syncRecording } from './_harness'
import { type PtdRow, World } from './_model'
import { type Dataset, loadChain } from './_recording'
import { worldOf } from './_worlds'

export { at, expectOk, expectProblem, get, type Res }

export interface Fx {
  name: string
  files: string[]
  db: string
  api: Api
  node: M2FakeNode
  w: World
  vsCache: Map<number, Map<string, any>>
  ecoCache: Map<string, string>
  // answers of the methods of earlier milestones the expectations read, by height
  cache: Map<string, any>
}

// Every segment of the files in one database, and the API over it
export async function openFiles(name: string, files: string[], tag: string, w?: World): Promise<Fx> {
  const db = dbName(`${tag}_${name}`)
  for (const f of files) await syncRecording(db, f)
  const node = await new M2FakeNode().start()
  const api = await startApi(db, { proxy: node })
  const world = w ?? new World(files.map((f) => loadChain(f)))
  return { name, files, db, api, node, w: world, vsCache: new Map(), ecoCache: new Map(), cache: new Map() }
}

export async function open(ds: Dataset, tag: string): Promise<Fx> {
  return openFiles(ds.name, ds.files, tag, worldOf(ds))
}

export async function close(fx: Fx | undefined): Promise<void> {
  await fx?.api.close()
  await fx?.node.stop()
}

export const getAt = (fx: Pick<Fx, 'api'>, path: string, h?: number): Promise<Res> =>
  get(fx.api, path, h === undefined ? {} : at(h))

// A method that answers: a suite over a missing route must be red, whatever the 404 cases say
export async function alive(fx: Pick<Fx, 'api'>, path: string): Promise<void> {
  expectOk(await getAt(fx, path))
}

export const enc = encodeURIComponent

export const notAvailable = (name: string): string => `parameter ${name} is not available in this version`

export const unknownParameter = (name: string): string => `unknown parameter "${name}"`

// A response object holds its registry fields and no later one
export function shape(object: string, body: unknown, optional: string[] = [], milestone: 'M5a2' | 'M6' = 'M5a2'): void {
  expectRegistryShape(object, milestone === 'M6' ? body : withoutM6(object, body), {
    milestone,
    closed: true,
    optional,
  })
}

// Heights around the given ones inside [first, last]
export function around(w: World, heights: number[]): number[] {
  const set = new Set<number>()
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

// The heights a method is read at: the edges, the segment starts and the blocks where accreditation state changed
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

// The VS entries at a height by id: the owner and the identifier the joins of the responses read
export async function vsAt(fx: Fx, h: number): Promise<Map<string, any>> {
  const hit = fx.vsCache.get(h)
  if (hit) return hit
  const rows = await pages(fx, '/v5/verifiable-service/list', 'verifiable_services', '', at(h))
  const m = new Map<string, any>(rows.map((v) => [v.id, v]))
  fx.vsCache.set(h, m)
  return m
}

// The ecosystem of each schema (it never changes)
export async function ecoOfSchema(fx: Fx, schema: string): Promise<string> {
  if (fx.ecoCache.size === 0) {
    for (const s of await pages(fx, '/v5/credential-schema/list', 'schemas')) fx.ecoCache.set(s.id, s.ecosystem_id)
  }
  return fx.ecoCache.get(schema) as string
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

export const ptdKey = (r: PtdRow): string => `${r.vs}/${r.schema}/${r.role}`
export const numSort = (xs: string[]): string[] => [...new Set(xs)].sort((a, b) => Number(a) - Number(b))
export const uniq = (xs: string[]): string[] => [...new Set(xs)].sort()

// The trust deposit params in force at a height (TD-QRY-2, an earlier milestone)
export async function tdParamsAt(fx: Fx, h: number): Promise<{ params: any; pending: string | null }> {
  const k = `tdparams${h}`
  const hit = fx.cache.get(k)
  if (hit) return hit
  const body = expectOk(await getAt(fx, '/v5/trust-deposit/params', h))
  const out = { params: body.params, pending: body.pending_tu_decay_rate ?? null }
  fx.cache.set(k, out)
  return out
}

export interface RateInfo {
  rate: bigint
  scale: number
  usable: boolean
}

// The exchange rate that prices the native coin in the main fiat currency at a height (XR-QRY-1, an earlier milestone)
export async function rateAt(fx: Fx, h: number): Promise<RateInfo | null> {
  const k = `rate${h}`
  if (fx.cache.has(k)) return fx.cache.get(k)
  const { params } = await tdParamsAt(fx, h)
  const res = await getAt(
    fx,
    `/v5/exchange-rate/get?base_asset_type=FIAT&base_asset=${params.main_fiat_currency}&quote_asset_type=COIN&quote_asset=uvna`,
    h
  )
  let out: RateInfo | null = null
  if (res.status === 200) {
    const x = res.json.exchange_rate
    out = { rate: BigInt(x.rate), scale: Number(x.rate_scale), usable: x.usable === true }
  }
  fx.cache.set(k, out)
  return out
}

// The seconds of a "<n>s" duration
export const secondsOf = (d: string): bigint => BigInt(d.replace(/s$/, ''))
