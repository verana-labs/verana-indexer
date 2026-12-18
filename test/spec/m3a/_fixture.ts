// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Shared set-up and checks of the M3a specs.
import { Buffer } from 'node:buffer'
import { withoutExchange, withoutM5a1 } from '../../helper/m5a1_fields'
import { expectRegistryShape, type FieldRegistry, loadFieldRegistry } from '../../helper/registry_shape'
import { FakeNode } from '../m1b/_fake_node'
import { at, expectOk, get, type Res } from '../m1b/_http'
import { loadSchemas, worldsOfFiles } from '../m5b/_fixture'
import { type Api, dbName as m1bDbName, startApi, syncRecording } from './_harness'
import { ecosystemJson, type Item, schemaJson, World } from './_model'
import { SEG1, SEG2, seg1, seg2 } from './_recording'

export { FakeNode }

// One database per scenario; the prefix keeps the global teardown dropping them
export const dbName = (tag: string): string => m1bDbName(`m3a_${tag}`)

export interface Fx {
  db: string
  api: Api
  node: FakeNode
  w: World
}

let full: World | null = null
let genesisOnly: World | null = null

// The expected model of both segments (indexed from the first genesis), and of the second segment alone
export const worldFull = (): World => {
  full ??= new World([seg1(), seg2()])
  return full
}
export const worldGenesis = (): World => {
  genesisOnly ??= new World([seg2()])
  return genesisOnly
}

export const LAST = 961
export const SEG1_LAST = 918

// Both segments in one database, and the API over it with a fake node behind it
export async function openFull(tag: string): Promise<Fx> {
  const db = dbName(tag)
  await syncRecording(db, SEG1)
  await syncRecording(db, SEG2)
  const node = await new FakeNode().start()
  const api = await startApi(db, { proxy: node })
  const w = worldFull()
  await loadDerived(api, w)
  return { db, api, node, w }
}

// The second segment alone: its genesis seeds every entity (ecosystems, schemas, rates)
export async function openGenesis(tag: string): Promise<Fx> {
  const db = dbName(tag)
  await syncRecording(db, SEG2)
  const node = await new FakeNode().start()
  const api = await startApi(db, { proxy: node })
  const w = worldGenesis()
  await loadDerived(api, w)
  return { db, api, node, w }
}

export async function close(fx: Fx | undefined): Promise<void> {
  await fx?.api.close()
  await fx?.node.stop()
}

// The registry with the owner fixes of ruling A26 applied (the fixture copy still has the digest's drift)
let registry: FieldRegistry | null = null
export function m3aRegistry(): FieldRegistry {
  if (registry) return registry
  const fixes: Record<string, string> = {
    'Ecosystem.active_schemas': 'M3a',
    'Ecosystem.acceptances': 'M3b',
    'Ecosystem.fiat_value': 'M5b',
    'Ecosystem.versions': 'M3b',
  }
  registry = new Map()
  for (const [object, rows] of loadFieldRegistry()) {
    registry.set(
      object,
      rows.map((r) => ({ ...r, owner: fixes[`${object}.${r.field}`] ?? r.owner }))
    )
  }
  return registry
}

// active_version and acceptance_deadline of an ecosystem are M3b in the registry; ec still serves the stored values
const M3B_ECOSYSTEM_FIELDS = ['active_version', 'acceptance_deadline', 'acceptances', 'acceptances_current', 'versions']

export function shape(object: string, body: unknown): void {
  let checked = body
  if (object === 'Ecosystem' && body !== null && typeof body === 'object') {
    checked = Object.fromEntries(Object.entries(body).filter(([k]) => !M3B_ECOSYSTEM_FIELDS.includes(k)))
  }
  expectRegistryShape(object, withoutM5a1(object, checked), { milestone: 'M3a', closed: true, registry: m3aRegistry() })
}

export const enc = encodeURIComponent

export const J = (v: unknown): string => JSON.stringify(v)

// Heights at which the response of an entity can change, plus the edges around them
export function around(heights: number[], extra: number[] = []): number[] {
  const set = new Set<number>(extra)
  for (const h of heights) {
    for (const d of [-1, 0, 1]) if (h + d >= 1 && h + d <= LAST) set.add(h + d)
  }
  return [...set].sort((a, b) => a - b)
}

// A page of a list method, all pages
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

export const idsOf = (rows: any[]): string[] => rows.map((r) => r.id)

// The whole history of an entity, oldest first, in one page
export async function whole(fx: Fx, path: string, query = '', h?: number): Promise<any> {
  const q = ['sort=id', 'limit=1024', query].filter(Boolean).join('&')
  return expectOk(await get(fx.api, `${path}?${q}`, h === undefined ? {} : at(h)))
}

// One comparable line per item: where it happened and what it is about
export const lineOf = (i: any): string =>
  [
    i.height,
    i.tx_hash ?? '-',
    i.msg_index ?? '-',
    i.event?.module ?? '-',
    i.event?.type ?? '-',
    i.entity_type,
    i.entity_key,
  ].join('|')

export const lineOfExp = (e: Item): string =>
  [
    e.height,
    e.tx_hash ?? '-',
    e.msg_index ?? '-',
    e.event?.module ?? '-',
    e.event?.type ?? '-',
    e.entity_type,
    e.entity_key,
  ].join('|')

// The order of the items of one event (and of the GENESIS items of a segment) over several entities is not stated by
// the spec: lines of one event are compared as a set, events in order
export function canon(lines: string[]): string[] {
  const out: string[] = []
  let run: string[] = []
  let key = ''
  const flush = () => out.push(...run.sort())
  for (const l of lines) {
    const k = l.split('|').slice(0, 3).join('|')
    if (k !== key) {
      flush()
      run = []
      key = k
    }
    run.push(l)
  }
  flush()
  return out
}

// The ecosystems the gf increase events touch: active_version and acceptance_deadline follow M3b (ruling A3)
export const INCREASED = ['1', '14', '15']
// Schemas whose export carries root_accreditation_ids, which follow the ac events (M5a1)
export const ROOTED: string[] = seg2()
  .appState.cs.credential_schemas.filter((s: any) => s.root_accreditation_ids.length > 0)
  .map((s: any) => s.id)

export const NO_RESTART = Number.MAX_SAFE_INTEGER

const M3A_TYPES = ['ECOSYSTEM', 'CREDENTIAL_SCHEMA', 'EXCHANGE_RATE', 'EXCHANGE_RATE_AUTHORIZATION']

// Keys of the gf versions of an ecosystem in a feed of genesis items, and of their documents
function ecosystemGf(items: any[]): { versions: Set<string>; documents: Set<string> } {
  const genesis = items.filter((i) => i.origin === 'GENESIS')
  const versions = new Set<string>(
    genesis
      .filter(
        (i) =>
          i.entity_type === 'GOVERNANCE_FRAMEWORK_VERSION' &&
          i.changes?.ecosystem_id !== undefined &&
          i.changes.ecosystem_id !== null &&
          i.changes.ecosystem_id !== '0'
      )
      .map((i) => i.entity_key)
  )
  const documents = new Set<string>(
    genesis
      .filter((i) => i.entity_type === 'GOVERNANCE_FRAMEWORK_DOCUMENT' && versions.has(String(i.changes?.gfv_id)))
      .map((i) => i.entity_key)
  )
  return { versions, documents }
}

// The M3a part of a feed of items. The gf items of other events are M3b. At a restart height the interim indexer may
// give GENESIS items for what only later milestones keep equal (root accreditations of schemas), which the tests do
// not hold against it
export function m3aItems(items: any[], restart: number): any[] {
  const ecoGf = ecosystemGf(items)
  return items.filter((i) => {
    if (i.origin === 'GENESIS') {
      if (Number(i.height) >= restart) {
        if (i.entity_type === 'CREDENTIAL_SCHEMA') return !ROOTED.includes(i.entity_key)
        return (
          M3A_TYPES.includes(i.entity_type) ||
          ['GOVERNANCE_FRAMEWORK_VERSION', 'GOVERNANCE_FRAMEWORK_DOCUMENT'].includes(i.entity_type)
        )
      }
      // the gf rows of the first genesis are those of the ecosystems seeded next to the corporations' (E9)
      if (i.entity_type === 'GOVERNANCE_FRAMEWORK_VERSION') return ecoGf.versions.has(i.entity_key)
      if (i.entity_type === 'GOVERNANCE_FRAMEWORK_DOCUMENT') return ecoGf.documents.has(i.entity_key)
      return M3A_TYPES.includes(i.entity_type)
    }
    if (i.event === null) return M3A_TYPES.includes(i.entity_type)
    return ['ec', 'cs', 'xr'].includes(i.event.module) && i.event.type !== 'update_module_parameters'
  })
}

// Compares an item with its expectation: the fields every item carries, then `changes` and `previous`
export function expectItem(got: any, want: Item, label = ''): void {
  const at = `${label} item ${lineOfExp(want)}`
  const base = {
    origin: got.origin,
    height: got.height,
    time: got.time,
    tx_hash: got.tx_hash,
    msg_index: got.msg_index,
    proposal_id: got.proposal_id,
    msg: got.msg,
    msg_type_url: got.msg_type_url,
    msg_type: got.msg_type,
    signer: got.signer,
    corporation_id: got.corporation_id,
    event: got.event,
    attributes: got.attributes,
    entity_type: got.entity_type,
    entity_key: got.entity_key,
  }
  expect({ at, ...base }).toEqual({
    at,
    origin: want.origin,
    height: String(want.height),
    time: want.time,
    tx_hash: want.tx_hash,
    msg_index: want.msg_index,
    proposal_id: want.proposal_id,
    msg: want.msg,
    msg_type_url: want.msg_type_url,
    msg_type: want.msg_type,
    signer: want.signer,
    corporation_id: want.corporation_id,
    event: want.event,
    attributes: want.attributes,
    entity_type: want.entity_type,
    entity_key: want.entity_key,
  })
  if (want.origin === 'PROPOSAL') expect(got.message).toEqual(want.message)
  else if (want.message) expect(got.message).toEqual(withoutType(want.message))
  else expect(got.message).toBeNull()
  if (want.changes !== null) {
    expect({ at, changes: got.changes }).toEqual({ at, changes: want.changes })
    expect({ at, previous: got.previous }).toEqual({ at, previous: want.previous })
  } else {
    expect(got.previous).toEqual(want.previous)
  }
}

// A TX-path message carries no `@type`
const withoutType = ({ '@type': _type, ...rest }: Record<string, any>): Record<string, any> => rest

export const sorted = (a: string[]): string[] => [...a].sort((x, y) => Number(x) - Number(y))

// The heights at which a versioned entity changes, with the edges around them, the segment edges and the last block
export function versionHeights(list: { h: number }[] | undefined): number[] {
  return around(
    (list ?? []).map((v) => v.h),
    [SEG1_LAST, SEG1_LAST + 1, LAST]
  )
}

// GET with the header, the body parsed
export const getAt = (fx: Fx, path: string, h?: number): Promise<Res> => get(fx.api, path, h === undefined ? {} : at(h))

// An `Ecosystem` as served without the fields of later milestones (acceptances, versions, participants): the M3a model has none
export function withoutGf(e: any): any {
  const {
    acceptances: _n,
    acceptances_current: _c,
    versions: _v,
    participant_corporations: _p,
    barred_corporations: _b,
    ...kept
  } = e
  return withoutExchange('Ecosystem', kept)
}

const derivedOf = (w: World) => {
  const files = w.chains.map((c) => c.path)
  return worldsOfFiles(`m3aspec:${files.join('|')}`, files).d
}

// The schemas the derived model joins by, read from the API of the recordings it is built from
export const loadDerived = (api: Api, w: World): Promise<void> => loadSchemas({ api, d: derivedOf(w) })

// An Ecosystem and a CredentialSchema as the model serves them: the M3a fields and the counters, flags and active root of
// accreditations from the model of the same recordings. The exchange counters are not part of it.
export const ecosystemWant = (w: World, id: string, h: number): any => ({
  ...ecosystemJson(w, id, h),
  ...derivedOf(w).ecoCounters(id, h),
})
export const schemaWant = (w: World, id: string, h: number): any => {
  const d = derivedOf(w)
  return { ...schemaJson(w, id, h), ...d.schemaCounters(id, h), active_root_accreditation_id: d.activeRoot(id, h) }
}

// The fields every request refuses, with the parameter's name: the later-milestone parameters of ruling A11
export const notAvailable = (name: string): RegExp => new RegExp(`${name}.*not available in this version`)

// The M3a items of an actual feed are the expected ones, events in order, and each item has its expected content
export function expectFeed(actual: any[], want: Item[], restart: number, label = ''): void {
  const got = m3aItems(actual, restart)
  expect(canon(got.map(lineOf))).toEqual(canon(want.map(lineOfExp)))
  // items with the same line (two events of one transaction on one entity) pair in order
  const byLine = new Map<string, any[]>()
  for (const i of [...got].sort((x, y) => (BigInt(x.id) < BigInt(y.id) ? -1 : 1))) {
    byLine.set(lineOf(i), [...(byLine.get(lineOf(i)) ?? []), i])
  }
  const used = new Map<string, number>()
  for (const w of [...want].sort((x, y) => x.seq - y.seq)) {
    const line = lineOfExp(w)
    const n = used.get(line) ?? 0
    used.set(line, n + 1)
    expectItem(byLine.get(line)?.[n], w, label)
  }
  // processing order: heights never decrease and ids increase
  for (let i = 1; i < got.length; i++) {
    expect(BigInt(got[i].id) > BigInt(got[i - 1].id) || got[i].id === got[i - 1].id).toBe(true)
  }
}

// Keys of the entities an ecosystem history holds: the ecosystem, and its first governance framework version and
// document (created with it), or those of the genesis that seeds it
export function ecoKeys(w: World, ecoId: string): [string, string][] {
  const out: [string, string][] = [['ECOSYSTEM', ecoId]]
  const create = w.items.find(
    (i) => i.entity_type === 'ECOSYSTEM' && i.entity_key === ecoId && i.event?.type === 'create_ecosystem'
  )
  if (create) {
    out.push(
      ['GOVERNANCE_FRAMEWORK_VERSION', create.attributes.gfv_id],
      ['GOVERNANCE_FRAMEWORK_DOCUMENT', create.attributes.gfd_id]
    )
  }
  const gf = w.chains[0].appState.gf
  const versions = (gf?.versions ?? []).filter((v: any) => v.ecosystem_id === ecoId)
  for (const v of versions) out.push(['GOVERNANCE_FRAMEWORK_VERSION', v.id])
  for (const d of gf?.documents ?? [])
    if (versions.some((v: any) => v.id === d.gfv_id)) out.push(['GOVERNANCE_FRAMEWORK_DOCUMENT', d.id])
  return out
}

export const wantOf = (w: World, keys: [string, string][], upTo = Number.MAX_SAFE_INTEGER): Item[] =>
  w.items.filter((i) => i.height <= upTo && keys.some(([t, k]) => i.entity_type === t && i.entity_key === k))

// A CredentialSchema as served against the model. `modified` of a schema whose export carries root accreditations may be
// newer than the M3a items give (the interim restart item, ROOTED)
export function csEqual(got: any, want: any): void {
  const { modified: gm, root_accreditation_ids: _roots, ...rest } = got
  const { modified: wm, ...w } = want
  expect(withoutExchange('CredentialSchema', rest)).toEqual(w)
  if (ROOTED.includes(got.id))
    expect(BigInt(Date.parse(`${gm.slice(0, 19)}Z`)) >= BigInt(Date.parse(`${wm.slice(0, 19)}Z`))).toBe(true)
  else expect(gm).toBe(wm)
}

export const rawBytes = async (api: Pick<Api, 'url'>, path: string, headers: Record<string, string> = {}) => {
  const res = await fetch(`${api.url}${path}`, { headers })
  return { status: res.status, headers: res.headers, bytes: Buffer.from(await res.arrayBuffer()) }
}

// Routing of an expected item: the entries it links to, the identifiers that match them at its block, their owners
export function routingOf(
  w: World,
  i: Item
): { vs_ids: string[]; vids: string[]; corporation_ids: string[]; network: boolean } {
  const t = w.ns(i.height)
  const vids = [...new Set(i.vs_ids.flatMap((v) => w.vidsAt(v, i.height, t)))]
  const owners = i.vs_ids.map((v) => w.ownerOf(v)).filter((c): c is string => c !== undefined)
  return {
    vs_ids: i.vs_ids,
    vids,
    corporation_ids: [...new Set([...owners, ...(i.corporation_id ? [i.corporation_id] : [])])],
    network: i.network,
  }
}

// The expected items as events with their routing fields, for the selection rules of the spec
export function expectedEvents(w: World): any[] {
  return w.items.map((i) => ({
    ...i,
    ...routingOf(w, i),
    accounts: i.signer ? [i.signer.toLowerCase()] : [],
    exchange_id: null,
  }))
}
