// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Shared set-up and checks of the specs.
import '../m1b/_env'
import { expectRegistryShape } from '../../helper/registry_shape'
import { at, expectOk, expectProblem, get, type Res } from '../m1b/_http'
import { M2FakeNode } from '../m2/_fake_node'
import { type Api, dbName, startApi, syncRecording } from './_harness'
import { ANCHORING, heuristicAnchoring, M6Model } from './_model'
import { type Dataset, loadChain } from './_recording'

export { at, expectOk, expectProblem, get, type Res }

export interface Fx {
  name: string
  files: string[]
  db: string
  api: Api
  node: M2FakeNode
  m: M6Model
  vsCache: Map<number, Map<string, any>>
  schemas: Map<string, any>
  corps: Map<string, any>
  byPolicy: Map<string, string>
}

export const enc = encodeURIComponent

export const notAvailable = (name: string): string => `parameter ${name} is not available in this version`

// Every segment of the files in one database, the API over it, and the model built with the schemas the API serves
export async function openFiles(name: string, files: string[], tag: string): Promise<Fx> {
  const db = dbName(`${tag}_${name}`)
  for (const f of files) await syncRecording(db, f)
  const node = await new M2FakeNode().start()
  const api = await startApi(db, { proxy: node })
  const chains = files.map((f) => loadChain(f))
  const fx = {
    name,
    files,
    db,
    api,
    node,
    vsCache: new Map(),
    schemas: new Map<string, any>(),
    corps: new Map<string, any>(),
    byPolicy: new Map<string, string>(),
  } as unknown as Fx
  for (const s of await pages(fx, '/v5/credential-schema/list', 'schemas')) fx.schemas.set(s.id, s)
  for (const c of await pages(fx, '/v5/corporation/list', 'corporations')) {
    fx.corps.set(c.id, c)
    fx.byPolicy.set(c.policy_address, c.id)
  }
  const fallback = heuristicAnchoring(chains)
  fx.m = new M6Model(chains, (s) => fx.schemas.get(s)?.credential_anchoring ?? fallback(s))
  return fx
}

export const open = (ds: Dataset, tag: string): Promise<Fx> => openFiles(ds.name, ds.files, tag)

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

// A response object holds its registry fields and no later one
export function shape(object: string, body: unknown, optional: string[] = []): void {
  expectRegistryShape(object, body, { milestone: 'M6', closed: true, optional })
}

// Pages of a list method until a short page, on max_id
export async function pages(
  fx: Pick<Fx, 'api'>,
  path: string,
  field: string,
  query = '',
  headers: Record<string, string> = {},
  limit = 1024,
  key = 'id'
): Promise<any[]> {
  // ascending pages continue above the last id, descending ones below it
  const ascending = /(^|&)sort=(%2B)?id(&|$)/.test(query)
  const out: any[] = []
  let cursor: string | null = null
  for (;;) {
    const bound = cursor === null ? '' : ascending ? `min_id=${BigInt(cursor) + 1n}` : `max_id=${cursor}`
    const q = [query, `limit=${limit}`, bound].filter(Boolean).join('&')
    const body = expectOk(await get(fx.api, `${path}${path.includes('?') ? '&' : '?'}${q}`, headers))
    out.push(...body[field])
    if (body[field].length < limit) return out
    cursor = body[field][body[field].length - 1][key]
  }
}

// Every item of a block through List Changes, paged on id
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

// The VS entries at a height by id
export async function vsAt(fx: Fx, h: number): Promise<Map<string, any>> {
  const hit = fx.vsCache.get(h)
  if (hit) return hit
  const rows = await pages(fx, '/v5/verifiable-service/list', 'verifiable_services', '', at(h))
  const m = new Map<string, any>(rows.map((v) => [v.id, v]))
  fx.vsCache.set(h, m)
  return m
}

// Heights around the given ones inside [first, last]
export function around(fx: Fx, heights: number[]): number[] {
  const set = new Set<number>()
  for (const h of heights)
    for (const d of [-1, 0, 1]) if (h + d >= fx.m.firstHeight && h + d <= fx.m.lastHeight) set.add(h + d)
  return [...set].sort((a, b) => a - b)
}

// At most `n` heights of the list, evenly spread, edges kept
export function spread(heights: number[], n: number): number[] {
  if (heights.length <= n) return heights
  const out = new Set<number>([heights[0], heights[heights.length - 1]])
  for (let i = 1; i < n - 1; i++) out.add(heights[Math.floor((i * (heights.length - 1)) / (n - 1))])
  return [...out].sort((a, b) => a - b)
}

// The heights a digest or exchange method is read at: the edges, the segment starts and the blocks where a row
// was created, revoked, ended or swept
export function probeHeights(fx: Fx, n = 16): number[] {
  const m = fx.m
  const set = new Set<number>([m.firstHeight, m.lastHeight, ...m.segStarts])
  for (const s of m.segStarts) if (s > m.firstHeight) set.add(s - 1)
  for (const r of m.digests) {
    set.add(r.createdHeight)
    if (r.revokedHeight !== null) set.add(r.revokedHeight)
    if (r.end) set.add(r.end.height)
    if (r.swept !== null) set.add(r.swept)
  }
  for (const r of m.recs) set.add(r.height)
  const all = [...set].filter((h) => h >= m.firstHeight && h <= m.lastHeight).sort((a, b) => a - b)
  return spread(all, n)
}

// Ids the API gave each model row, matched on what identifies it
export interface Ids {
  digest: Map<number, string>
  rec: Map<number, string>
  recSeq: Map<string, number>
}

const idsCache = new WeakMap<Fx, Ids>()
export async function idsOf(fx: Fx): Promise<Ids> {
  const hit = idsCache.get(fx)
  if (hit) return hit
  const out: Ids = { digest: new Map(), rec: new Map(), recSeq: new Map() }
  const rows = await pages(fx, '/v5/digest/list', 'digests', 'include_deleted=true&sort=id')
  const key = (d: string, h: string | number, vs: string, schema: string | null) => `${d}|${h}|${vs}|${schema}`
  const byKey = new Map<string, string>(rows.map((r) => [key(r.digest, r.created_height, r.vs_id, r.schema_id), r.id]))
  for (const r of fx.m.digests) {
    const id = byKey.get(key(r.digest, r.createdHeight, r.vs, r.schema))
    if (id !== undefined) out.digest.set(r.seq, id)
  }
  const recs = await pages(fx, '/v5/exchange-record/list', 'exchange_records', 'sort=id')
  for (const [i, r] of recs.entries()) {
    out.rec.set(i, r.id)
    out.recSeq.set(r.id, i)
  }
  idsCache.set(fx, out)
  return out
}

export { ANCHORING }
