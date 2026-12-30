// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of the node and the API
// The node's REST answers of a recording, each compared field by field with what the API serves at the same height.
import { readdirSync, readFileSync } from 'node:fs'
import path from 'node:path'
import { gunzipSync } from 'node:zlib'

export interface NodeAnswer {
  path: string
  status: number
  body: any
}

export interface AnswerFile {
  name: string
  height: number
  answers: NodeAnswer[]
}

export const answerFiles = (dir: string): AnswerFile[] =>
  readdirSync(dir)
    .filter((f) => f.endsWith('.json.gz'))
    .map((f) => {
      const doc = JSON.parse(gunzipSync(readFileSync(path.join(dir, f))).toString('utf8'))
      return { name: f.replace('.json.gz', ''), height: Number(doc.height), answers: doc.answers }
    })
    .sort((a, b) => a.height - b.height)

export interface Served {
  status: number
  body: any
}

export type Get = (path: string, height: number) => Promise<Served>

// Values the indexer reads from the node on request (no node is configured here)
const PROXIED = new Set(['remaining_spend', 'budget', 'members_without_validator', 'validators_without_seat'])

// Unsigned integers the node renders as strings and the API as numbers
const NUMBERS = new Set(['vs_max_published_credentials', 'vs_max_document_size'])

const TIME = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$/

const instant = (t: string): string => t.replace(/(\.\d*?)0+Z$/, '$1Z').replace(/\.Z$/, 'Z')

// The node's zero id and empty string are the API's null
const absent = (key: string, node: unknown): boolean =>
  node === '' || (String(node) === '0' && (/(^|_)id$/.test(key) || key === 'accepted_cgf_version'))

const show = (v: unknown): string => (v === undefined ? 'missing' : JSON.stringify(v).slice(0, 160))

// The member of a list that stands for the same thing on both sides
const identity = (v: any): string =>
  String(v?.delegate ?? v?.feeder ?? v?.sponsored_corporation_id ?? v?.msg_type_url ?? v?.id ?? JSON.stringify(v))

export function differences(node: any, got: any, at: string, key = ''): string[] {
  if (node === null || typeof node !== 'object') {
    if (got === null && absent(key, node)) return []
    if (NUMBERS.has(key) && typeof got === 'number' && node === String(got)) return []
    if (typeof node === 'string' && typeof got === 'string' && TIME.test(node) && TIME.test(got))
      return instant(node) === instant(got) ? [] : [`${at}: node ${show(node)}, indexer ${show(got)}`]
    return got === node ? [] : [`${at}: node ${show(node)}, indexer ${show(got)}`]
  }
  if (Array.isArray(node)) {
    if (!Array.isArray(got)) return [`${at}: node ${show(node)}, indexer ${show(got)}`]
    const by = new Map(got.map((g) => [identity(g), g]))
    const out: string[] = []
    if (node.length !== got.length) out.push(`${at}: node ${node.length} entries, indexer ${got.length}`)
    node.forEach((n, i) => {
      const g = n !== null && typeof n === 'object' ? by.get(identity(n)) : got[i]
      out.push(...differences(n, g, `${at}[${identity(n)}]`, key))
    })
    return out
  }
  if (got === null || typeof got !== 'object') return [`${at}: node ${show(node)}, indexer ${show(got)}`]
  return Object.entries(node).flatMap(([k, v]) =>
    PROXIED.has(k) && (got[k] === null || got[k] === undefined) ? [] : differences(v, got[k], `${at}.${k}`, k)
  )
}

// The groups of Get Network Parameters that hold the parameters of a node module
const PARAMS: Record<string, string[]> = {
  ac: ['accreditation'],
  co: ['corporation'],
  cs: ['credential_schema'],
  de: ['delegation'],
  di: ['digests'],
  ec: ['ecosystem'],
  gf: ['governance_framework', 'network_governance'],
  td: ['trust_deposit', 'native_denom', 'network_fees'],
  vs: ['verifiable_service'],
  xr: ['exchange_rate'],
}

// A sponsorship entry of the node wraps the object the API serves flat
const flat = (x: any): any => (x?.sponsorship ? { ...x.sponsorship, ...x, sponsorship: undefined } : x)
const sponsorships = (list: any[]): any[] => list.map((x) => JSON.parse(JSON.stringify(flat(x))))

// Node routes with no API method: the council holds, and a probe that names no schema
const UNCOMPARED = new Set(['/poa/v1/holds', '/cs/v1/get'])

const q = (v: string): string => encodeURIComponent(v)

// The API method of a node route and the part of each answer that has to agree
export async function compare(a: NodeAnswer, h: number, get: Get): Promise<string[]> {
  const url = new URL(a.path, 'http://node')
  const p = url.searchParams
  const parts = url.pathname.split('/').slice(1)
  const route = `${parts[0]}/${parts.slice(2).join('/')}`
  const tail = parts[3]
  const at = `${a.path}`
  const same = async (target: string, pick: (node: any) => any, mine: (got: any) => any): Promise<string[]> => {
    const res = await get(target, h)
    if (a.status !== 200)
      return res.status === 404 ? [] : [`${at}: node ${a.status}, indexer ${res.status} ${show(res.body)}`]
    if (res.status !== 200) return [`${at}: node 200, indexer ${res.status} ${show(res.body)}`]
    return differences(pick(a.body), mine(res.body), at)
  }
  const whole = (x: any): any => x
  const one =
    (k: string) =>
    (x: any): any =>
      x?.[k]

  if (UNCOMPARED.has(a.path)) return []
  if (parts[2] === 'params') {
    const res = await get('/v5/indexer/params', h)
    if (res.status !== 200) return [`${at}: node 200, indexer ${res.status} ${show(res.body)}`]
    const groups = PARAMS[parts[0]].map((g) => res.body.params[g])
    const { params, ...rest } = a.body
    return differences({ ...params, ...rest }, Object.assign({}, ...groups), at)
  }
  switch (route.replace(/\/(\d+)$/, '')) {
    case 'ac/get':
      return same(`/v5/accreditation/get/${p.get('id')}`, one('accreditation'), one('accreditation'))
    case 'ac/list':
      return same(
        `/v5/accreditation/list?vs_id=${p.get('vs_id')}&limit=1024`,
        one('accreditations'),
        one('accreditations')
      )
    case 'co/get':
      return same(`/v5/corporation/get/${p.get('corporation_id')}?gf_data=ALL`, one('corporation'), one('corporation'))
    case 'cs/get':
      return same(`/v5/credential-schema/get/${tail ?? p.get('id')}`, one('schema'), one('schema'))
    case 'cs/js':
      return same(`/v5/credential-schema/js/${tail}`, whole, whole)
    case 'de/authz/get':
      return same(
        `/v5/delegation/delegate-authorization?corporation_id=${p.get('corporation_id')}&delegate=${p.get('delegate')}`,
        one('delegate_authorization'),
        one('delegate_authorization')
      )
    case 'de/authz/list':
      return same(
        `/v5/delegation/delegate-authorizations?corporation_id=${p.get('corporation_id')}&limit=1024`,
        one('delegate_authorizations'),
        one('delegate_authorizations')
      )
    case 'de/sponsorship/list':
      return same(
        `/v5/delegation/sponsorships?sponsor_corporation_id=${p.get('sponsor_corporation_id')}&limit=1024`,
        (x) => sponsorships(x.sponsorships),
        one('sponsorships')
      )
    case 'de/sponsorship/get': {
      const res = await get(`/v5/delegation/sponsorship?${url.searchParams}`, h)
      // the API also serves a revoked sponsorship, as deleted
      if (a.status !== 200)
        return res.status === 404 || res.body?.sponsorship?.deleted === true
          ? []
          : [`${at}: node ${a.status}, indexer ${res.status} ${show(res.body)}`]
      return res.status === 200
        ? differences(a.body.sponsorship, res.body.sponsorship, at)
        : [`${at}: node 200, indexer ${res.status} ${show(res.body)}`]
    }
    case 'di/get':
      return same(`/v5/digest/get?digest=${q(p.get('digest') as string)}`, one('digest'), one('digest'))
    case 'ec/get':
      return same(`/v5/ecosystem/get/${p.get('id')}?gf_data=ALL`, one('ecosystem'), one('ecosystem'))
    case 'gf/get':
      return same(`/v5/governance-framework/get/${p.get('id')}`, one('version'), one('version'))
    case 'gf/acceptance':
      return same(`/v5/governance-framework/acceptance?${url.searchParams}`, one('acceptance'), one('acceptance'))
    case 'poa/council':
      return same('/v5/council/get', whole, one('council'))
    case 'td/get': {
      const res = await get(`/v5/trust-deposit/get/${p.get('corporation_id')}`, h)
      if (a.status !== 200 || res.status !== 200)
        return a.status === res.status ? [] : [`${at}: node ${a.status}, indexer ${res.status} ${show(res.body)}`]
      const { trust_deposit, ...rest } = a.body
      return differences({ ...trust_deposit, ...rest }, res.body.trust_deposit, at)
    }
    case 'td/deposit/get':
      return same(`/v5/trust-deposit/participation?${url.searchParams}`, whole, whole)
    case 'td/gas-price':
      return same('/v5/trust-deposit/gas-price', whole, whole)
    case 'td/bar/get': {
      const res = await get(`/v5/trust-deposit/bar?${url.searchParams}`, h)
      // the API also serves a cleared bar, as deleted
      if (a.status !== 200)
        return res.status === 404 || res.body?.ecosystem_bar?.deleted === true
          ? []
          : [`${at}: node ${a.status}, indexer ${res.status} ${show(res.body)}`]
      return res.status === 200
        ? differences(a.body.ecosystem_bar, res.body.ecosystem_bar, at)
        : [`${at}: node 200, indexer ${res.status} ${show(res.body)}`]
    }
    case 'vs/get':
      return same(`/v5/verifiable-service/get/${p.get('id')}`, whole, (x) => ({
        ...x,
        budget: x.verifiable_service?.budget,
      }))
    case 'vs/list':
      return same(
        `/v5/verifiable-service/list?vs_account=${p.get('vs_account')}&limit=1024`,
        one('verifiable_services'),
        one('verifiable_services')
      )
    case 'xr/get':
      return same(`/v5/exchange-rate/get?id=${p.get('id')}`, whole, whole)
    case 'xr/price': {
      const res = await get(`/v5/exchange-rate/price?${url.searchParams}`, h)
      if (a.status !== 200) return res.status === 200 ? [`${at}: node ${a.status}, indexer 200 ${show(res.body)}`] : []
      return res.status === 200
        ? differences(a.body, res.body, at)
        : [`${at}: node 200, indexer ${res.status} ${show(res.body)}`]
    }
    default:
      return [`${at}: no API method is compared with this route`]
  }
}
