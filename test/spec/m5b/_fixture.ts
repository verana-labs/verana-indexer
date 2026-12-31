// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Shared set-up and checks of the specs.
import '../m1b/_env'
import { expectRegistryShape } from '../../helper/registry_shape'
import { at, expectOk, expectProblem, get, type Res } from '../m1b/_http'
import { World as GfWorld } from '../m3b/_model'
import { loadChain as loadGfChain } from '../m3b/_recording'
import { BenNode } from './_ben_node'
import { Derived, type Env, ROLE_FIELD, type SchemaInfo, type View } from './_derived'
import { type Api, dbName, startApi, syncRecording } from './_harness'
import { World } from './_model'
import { DATASETS, type Dataset, loadChain } from './_recording'

export { at, expectOk, expectProblem, get, type Res }

export interface Worlds {
  w: World
  gf: GfWorld
  d: Derived
}

const cache = new Map<string, Worlds>()

// The model of a set of files, the governance model beside it and the derived layer, built once per file set
export function worldsOfFiles(key: string, files: string[]): Worlds {
  let x = cache.get(key)
  if (!x) {
    const w = new World(files.map((f) => loadChain(f)))
    const gf = new GfWorld(files.map((f) => loadGfChain(f)))
    x = { w, gf, d: new Derived(w, gf) }
    cache.set(key, x)
  }
  return x
}
export const worldsOf = (ds: Dataset): Worlds => worldsOfFiles(ds.name, ds.files)

// The datasets that hold accreditations
export const WITH_AC = (): Dataset[] => DATASETS.filter((d) => worldsOf(d).w.ac.size > 0)
export const WITH_PTD = (): Dataset[] => DATASETS.filter((d) => worldsOf(d).w.ptd.length > 0)

export interface Fx {
  name: string
  files: string[]
  db: string
  api: Api
  node: BenNode
  w: World
  gf: GfWorld
  d: Derived
  envs: Map<number, Env>
  cache: Map<string, any>
}

export async function openFiles(name: string, files: string[], tag: string, key = name): Promise<Fx> {
  const db = dbName(`${tag}_${name}`)
  // IDX5_LIVE_API points the suites at a running API; the model is still built from the recordings
  const live = process.env.IDX5_LIVE_API
  if (live) {
    const { w, gf, d } = worldsOfFiles(key, files)
    const api: Api = { url: live, wsUrl: live.replace(/^http/, 'ws'), close: async () => {} }
    const node = { stop: async () => {} } as unknown as BenNode
    const fx: Fx = { name, files, db, api, node, w, gf, d, envs: new Map(), cache: new Map() }
    await loadSchemas(fx)
    return fx
  }
  for (const f of files) await syncRecording(db, f)
  const node = await new BenNode().start()
  const api = await startApi(db, { proxy: node, allChains: true })
  const { w, gf, d } = worldsOfFiles(key, files)
  const fx: Fx = { name, files, db, api, node, w, gf, d, envs: new Map(), cache: new Map() }
  await loadSchemas(fx)
  return fx
}

export const open = (ds: Dataset, tag: string): Promise<Fx> => openFiles(ds.name, ds.files, tag)

// A new API over the same database, so the proxy cache holds no answer of an earlier test
export async function freshApi(fx: Fx): Promise<void> {
  if (process.env.IDX5_LIVE_API) return
  await fx.api.close()
  fx.api = await startApi(fx.db, { proxy: fx.node, allChains: true })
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

export function shape(object: string, body: unknown, optional: string[] = []): void {
  expectRegistryShape(object, body, { milestone: 'M6', closed: true, optional })
}

// Pages of a list method until a short page, newest first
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

// The schemas the model joins by (ecosystem, modes, title); read once, at the head
export async function loadSchemas(fx: Pick<Fx, 'api' | 'd'>): Promise<void> {
  if (fx.d.schemas.size > 0) return
  const rows = await pages(fx, '/v5/credential-schema/list', 'schemas')
  const m = new Map<string, SchemaInfo>()
  for (const s of rows)
    m.set(s.id, {
      id: s.id,
      ecosystem_id: s.ecosystem_id,
      issuer_onboarding_mode: s.issuer_onboarding_mode,
      verifier_onboarding_mode: s.verifier_onboarding_mode,
      holder_onboarding_mode: s.holder_onboarding_mode,
      title: s.title,
      description: s.description,
    })
  fx.d.schemas = m
}

// The joins of earlier methods at a height: ecosystem controllers, identifiers, the entry limit
export async function envAt(fx: Fx, h: number): Promise<Env> {
  const hit = fx.envs.get(h)
  if (hit) return hit
  await loadSchemas(fx)
  const eco = await pages(fx, '/v5/ecosystem/list', 'ecosystems', '', at(h))
  const vs = await pages(fx, '/v5/verifiable-service/list', 'verifiable_services', '', at(h))
  const params = expectOk(await getAt(fx, '/v5/accreditation/params', h))
  const env: Env = {
    h,
    controller: new Map(eco.map((e: any) => [e.id, e.corporation_id])),
    vid: new Map(vs.map((v: any) => [v.id, v.vid])),
    maxEntries: Number(params.params.accreditation_max_entries_per_participation),
  }
  fx.envs.set(h, env)
  return env
}

// Spread of n heights over a sorted list, the edges kept
export function spread(heights: number[], n: number): number[] {
  if (heights.length <= n) return heights
  const out = new Set<number>([heights[0], heights[heights.length - 1]])
  for (let i = 1; i < n - 1; i++) out.add(heights[Math.floor((i * (heights.length - 1)) / (n - 1))])
  return [...out].sort((a, b) => a - b)
}

// The heights the derived values are read at: the edges, the segment starts, the blocks where the model changed an
// entry or a deposit, and the blocks where a derived flag flipped with no event
export function probeHeights(wd: Worlds, n = 16): number[] {
  const w = wd.w
  const set = new Set<number>([w.firstHeight, w.lastHeight, ...w.segStarts, ...w.changeHeights])
  for (const s of w.segStarts) if (s > w.firstHeight) set.add(s - 1)
  const all = [...set].filter((h) => h >= w.firstHeight && h <= w.lastHeight).sort((a, b) => a - b)
  const flips = flipOf(wd).filter((h) => h >= w.firstHeight && h <= w.lastHeight)
  const mixed = [...new Set([...spread(all, n), ...spread(flips, Math.ceil(n / 2))])]
  return mixed.sort((a, b) => a - b)
}

const flipCache = new WeakMap<Derived, number[]>()
export function flipOf(wd: Worlds): number[] {
  let f = flipCache.get(wd.d)
  if (!f) {
    f = wd.d.flipHeights()
    flipCache.set(wd.d, f)
  }
  return f
}

// Heights around the given ones inside the recordings
export function around(w: World, heights: number[]): number[] {
  const set = new Set<number>()
  for (const h of heights)
    for (const d of [-1, 0, 1]) if (h + d >= w.firstHeight && h + d <= w.lastHeight) set.add(h + d)
  return [...set].sort((a, b) => a - b)
}

// The M5b fields an entry of a response must carry, from the model
export function expectedAc(fx: Fx, env: Env, v: View, forCorp: string | null): Record<string, any> | null {
  const d = fx.d
  const a = d.actions(env, v, forCorp)
  if (a === null) return null
  const out: Record<string, any> = {
    accreditation_state: v.state,
    renewal_pending: v.renewal_pending,
    active: v.active,
    recognized: v.recognized,
    excluded_above: v.excluded_above,
    barred: v.barred,
    creation_path: v.creation_path,
    corporation_available_actions: a.corporation_available_actions,
    validator_available_actions: a.validator_available_actions,
    controller_available_actions: a.controller_available_actions,
    ...d.accCounters(v, env.h),
  }
  if (forCorp !== null) {
    out.available_actions = a.available_actions
    out.unavailable_actions = a.unavailable_actions
  }
  return out
}

export const AC_M5B_KEYS = [
  'accreditation_state',
  'renewal_pending',
  'active',
  'recognized',
  'excluded_above',
  'barred',
  'creation_path',
  'corporation_available_actions',
  'validator_available_actions',
  'controller_available_actions',
  'accreditations',
  ...Object.values(ROLE_FIELD).map((r) => `accreditations_${r}`),
  'tu',
  'ecosystem_slash_events',
  'children',
  ...Object.values(ROLE_FIELD)
    .filter((r) => r !== 'ecosystem')
    .map((r) => `children_${r}`),
]

export const pick = (o: any, keys: string[]): Record<string, any> => {
  const out: Record<string, any> = {}
  for (const k of keys) if (k in o) out[k] = o[k]
  return out
}

// Compares the M5b fields of a response entry with the model; false when the model cannot derive the entry here
export function expectAcLike(fx: Fx, env: Env, got: any, v: View, forCorp: string | null): boolean {
  const want = expectedAc(fx, env, v, forCorp)
  if (want === null) return false
  const keys = [...AC_M5B_KEYS, ...(forCorp !== null ? ['available_actions', 'unavailable_actions'] : [])]
  expect({ id: v.id, h: env.h, ...pick(got, keys) }).toEqual({ id: v.id, h: env.h, ...want })
  if (forCorp === null) {
    expect(Object.hasOwn(got, 'available_actions')).toBe(false)
    expect(Object.hasOwn(got, 'unavailable_actions')).toBe(false)
  }
  return true
}

export const ids = (rows: any[]): string[] => rows.map((r) => r.id)
export const asc = (xs: string[]): string[] => [...xs].sort((a, b) => Number(a) - Number(b))
export const desc = (xs: string[]): string[] => asc(xs).reverse()

// At most n entries of a block: one of each state and flag combination first, then an even spread
export function sampleViews(views: View[], n: number): View[] {
  const out: View[] = []
  const seen = new Set<string>()
  for (const v of views) {
    const k = `${v.state}|${v.creation_path}|${v.st.role}|${v.barred}|${v.excluded_above}|${v.recognized}|${v.renewal_pending}`
    if (seen.has(k)) continue
    seen.add(k)
    out.push(v)
  }
  const rest = views.filter((v) => !out.includes(v))
  const room = Math.max(0, n - out.length)
  for (let i = 0; i < room && rest.length > 0; i++) out.push(rest[Math.floor((i * rest.length) / room)])
  return out.slice(0, Math.max(n, 0)).sort((a, b) => Number(a.id) - Number(b.id))
}

// The corporations whose arrays are read for an entry: its relations, an ancestor, a stranger and an unknown id
export function corporationsFor(fx: Fx, env: Env, v: View): string[] {
  const d = fx.d
  const eco = d.ecoOfSchema(v.st.schema_id)
  const out = new Set<string>([v.corp])
  const C = env.controller.get(eco)
  if (C) out.add(C)
  const by = new Map(d.views(env.h).map((x) => [x.id, x]))
  let next = v.st.validator_accreditation_id
  let hops = 0
  while (next !== null && hops++ < 6) {
    const a = by.get(next)
    if (!a) break
    out.add(a.corp)
    next = a.st.validator_accreditation_id
  }
  const stranger = d.corpIds(env.h).find((c) => !out.has(c))
  if (stranger) out.add(stranger)
  out.add('987654321')
  return [...out]
}
