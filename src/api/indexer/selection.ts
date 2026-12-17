import type { Knex } from 'knex'
import type { ActivityItem, Db } from '../../core/types'
import {
  LIST_CAP,
  type ParamDef,
  ParseError,
  type Parser,
  param,
  parseAccount,
  parseBoolean,
  parseUint64,
  stringParser,
} from '../framework'
import {
  type EntryOwner,
  inWindow,
  listRoutingResolvers,
  ownersOf,
  type RoutingResolver,
  type VidRow,
  vidRowsOf,
} from './routing'

// Event selection shared by List Indexer Events and the subscription

export interface Filter {
  vsIds?: string[]
  vids?: string[]
  corporationId?: string
  corporationIds?: string[]
  // lower case
  exchangeIds?: string[]
  // lower case bech32
  accounts?: string[]
  network?: boolean
}

export type FilterSource = 'query' | 'subscribe'

export class FilterError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'FilterError'
  }
}

const idElement: Parser<string> = (raw) => parseUint64(raw).toString()
const vidElement: Parser<string> = stringParser(2048)
const exchangeElement: Parser<string> = (raw) => stringParser(256)(raw).toLowerCase()
const accountElement: Parser<string> = (raw) => parseAccount(raw).text

interface FieldSpec {
  // query parameter and subscribe field
  name: string
  key: keyof Filter
  element?: Parser<string>
  list: boolean
  max?: number
}

const FIELDS: FieldSpec[] = [
  { name: 'vs_ids', key: 'vsIds', element: idElement, list: true },
  { name: 'vids', key: 'vids', element: vidElement, list: true },
  { name: 'corporation_id', key: 'corporationId', element: idElement, list: false },
  { name: 'corporation_ids', key: 'corporationIds', element: idElement, list: true, max: LIST_CAP },
  { name: 'exchange_ids', key: 'exchangeIds', element: exchangeElement, list: true },
  { name: 'accounts', key: 'accounts', element: accountElement, list: true, max: LIST_CAP },
  { name: 'network', key: 'network', list: false },
]

const unique = (values: string[]): string[] => [...new Set(values)]

// Comma list: empty text is the empty list, an empty entry is malformed
function queryValue(spec: FieldSpec, raw: string): string[] | string | boolean {
  if (spec.key === 'network') return parseBoolean(raw)
  const element = spec.element as Parser<string>
  if (!spec.list) return element(raw)
  if (raw === '') return []
  const parts = raw.split(',')
  if (spec.max !== undefined && parts.length > spec.max) throw new ParseError(`must have at most ${spec.max} entries`)
  return unique(
    parts.map((part, i) => {
      try {
        return element(part)
      } catch (error) {
        if (error instanceof ParseError) throw new ParseError(`entry ${i + 1} ${error.message}`)
        throw error
      }
    })
  )
}

// JSON values are strict: a list is an array of strings, ids are strings, network is a boolean
function subscribeValue(spec: FieldSpec, value: unknown): string[] | string | boolean {
  if (spec.key === 'network') {
    if (typeof value !== 'boolean') throw new ParseError('must be a boolean')
    return value
  }
  const element = spec.element as Parser<string>
  const one = (v: unknown, at: string): string => {
    if (typeof v !== 'string') throw new ParseError(`${at}must be a string`)
    try {
      return element(v)
    } catch (error) {
      if (error instanceof ParseError) throw new ParseError(`${at}${error.message}`)
      throw error
    }
  }
  if (!spec.list) return one(value, '')
  if (!Array.isArray(value)) throw new ParseError('must be an array of strings')
  if (spec.max !== undefined && value.length > spec.max) throw new ParseError(`must have at most ${spec.max} entries`)
  return unique(value.map((v, i) => one(v, `entry ${i + 1} `)))
}

const QUERY_EXTRAS = new Set(['after_block_height', 'after_id', 'limit'])

// `query`: raw parameter strings. `subscribe`: the parsed JSON message, `action` is not a filter field
export function parseFilter(input: Record<string, unknown>, source: FilterSource): Filter {
  if (input === null || typeof input !== 'object' || Array.isArray(input)) {
    throw new FilterError('the filter must be an object')
  }
  const known = new Set(FIELDS.map((f) => f.name))
  for (const key of Object.keys(input)) {
    if (known.has(key) || (source === 'subscribe' ? key === 'action' : QUERY_EXTRAS.has(key))) continue
    throw new FilterError(`unknown parameter "${key}"`)
  }
  const filter: Filter = {}
  for (const spec of FIELDS) {
    const value = input[spec.name]
    if (value === undefined) continue
    try {
      if (source === 'query') {
        if (typeof value !== 'string') throw new ParseError('must be a string')
        ;(filter as Record<string, unknown>)[spec.key] = queryValue(spec, value)
      } else {
        ;(filter as Record<string, unknown>)[spec.key] = subscribeValue(spec, value)
      }
    } catch (error) {
      if (error instanceof ParseError) throw new FilterError(`parameter ${spec.name} ${error.message}`)
      throw error
    }
  }
  return filter
}

// The filter parameters of a route; `filterOfParams` turns the parsed values into a Filter
export const filterParams = (): ParamDef[] =>
  FIELDS.map((spec) => param(spec.name, (raw: string) => queryValue(spec, raw)))

export function filterOfParams(values: Record<string, unknown>): Filter {
  const filter: Record<string, unknown> = {}
  for (const spec of FIELDS) if (values[spec.name] !== undefined) filter[spec.key] = values[spec.name]
  return filter as Filter
}

// `network=false` is the same as no network
const networkOn = (filter: Filter): boolean => filter.network === true

const entryGiven = (f: Filter): boolean => f.vsIds !== undefined || f.vids !== undefined
const corporationGiven = (f: Filter): boolean => f.corporationId !== undefined || f.corporationIds !== undefined

export const isEmptyFilter = (f: Filter): boolean =>
  !entryGiven(f) && !corporationGiven(f) && f.exchangeIds === undefined && f.accounts === undefined && !networkOn(f)

const corporationSet = (f: Filter): string[] =>
  unique([...(f.corporationId === undefined ? [] : [f.corporationId]), ...(f.corporationIds ?? [])])

// What the registered resolvers say about the names a filter holds

export interface VidMatch extends VidRow {
  owner: { corporation: string; from: number } | null
}

export interface Resolution {
  // owners of the entries named by `vs_ids`
  vsOwners: EntryOwner[]
  // rows of the identifiers named by `vids`, with the owner of each entry
  vidRows: VidMatch[]
  // entries owned by the corporations of the filter
  corporationEntries: string[]
}

export const NO_RESOLUTION: Resolution = { vsOwners: [], vidRows: [], corporationEntries: [] }

export async function resolveFilter(
  db: Db,
  filter: Filter,
  resolvers: RoutingResolver[] = listRoutingResolvers()
): Promise<Resolution> {
  if (resolvers.length === 0) return NO_RESOLUTION
  const vsOwners = await ownersOf(db, { entries: filter.vsIds }, resolvers)
  const rows = await vidRowsOf(db, { vids: filter.vids }, resolvers)
  const entries = unique(rows.map((r) => r.entry))
  const owners = new Map((await ownersOf(db, { entries }, resolvers)).map((o) => [o.entry, o]))
  const owned = await ownersOf(db, { corporations: corporationSet(filter) }, resolvers)
  return {
    vsOwners,
    vidRows: rows.map((r) => {
      const o = owners.get(r.entry)
      return { ...r, owner: o ? { corporation: o.corporation, from: o.from } : null }
    }),
    corporationEntries: unique(owned.map((o) => o.entry)),
  }
}

// The routing columns of an activity item
export interface RoutedItem {
  id: string
  height: number
  signer: string | null
  corporationId: string | null
  vsIds: string[]
  corporationIds: string[]
  corpAll: boolean
  vidRefs: string[]
  accounts: string[]
  exchangeId: string | null
  network: boolean
}

export const routedOfItem = (item: ActivityItem): RoutedItem => ({
  id: String(item.id),
  height: item.height,
  signer: item.signer,
  corporationId: item.corporationId,
  vsIds: item.routing.vsIds.map(String),
  corporationIds: item.routing.corporationIds.map(String),
  corpAll: item.routing.corpAll,
  vidRefs: item.routing.vidRefs.map(String),
  accounts: item.routing.accounts,
  exchangeId: item.routing.exchangeId,
  network: item.routing.network,
})

export const routedOfRow = (row: Record<string, unknown>): RoutedItem => ({
  id: String(row.id),
  height: Number(row.height),
  signer: (row.signer as string | null) ?? null,
  corporationId: (row.corporation_id as string | null) ?? null,
  vsIds: (row.vs_ids as unknown[]).map(String),
  corporationIds: (row.corporation_ids as unknown[]).map(String),
  corpAll: row.corp_all as boolean,
  vidRefs: (row.vid_refs as unknown[]).map(String),
  accounts: row.accounts as string[],
  exchangeId: (row.exchange_id as string | null) ?? null,
  network: row.network as boolean,
})

// An event is of the network when no entry is linked to it at its block: none of its own, and it does not concern a
// corporation as a whole (a corporation owns an entry from its creation block)
const inNetwork = (item: RoutedItem): boolean => item.vsIds.length === 0 && !item.corpAll

const intersects = (a: string[], b: Set<string>): boolean => a.some((v) => b.has(v))

function entryMatches(item: RoutedItem, filter: Filter, res: Resolution): boolean {
  const vs = new Set(filter.vsIds ?? [])
  if (intersects(item.vsIds, vs)) return true
  const corporations = new Set(item.corporationIds)
  const ownedByItem = (o: { corporation: string; from: number } | null): boolean =>
    item.corpAll && o !== null && corporations.has(o.corporation) && item.height >= o.from
  if (res.vsOwners.some((o) => ownedByItem(o))) return true
  const refs = new Set(item.vidRefs)
  const entries = new Set(item.vsIds)
  return res.vidRows.some(
    (r) => refs.has(r.ref) || (inWindow(r, item.height) && (entries.has(r.entry) || ownedByItem(r.owner)))
  )
}

function corporationMatches(item: RoutedItem, filter: Filter, res: Resolution): boolean {
  const wanted = new Set(corporationSet(filter))
  if (item.corporationId !== null && wanted.has(item.corporationId)) return true
  if (intersects(item.corporationIds, wanted)) return true
  return intersects(item.vsIds, new Set(res.corporationEntries))
}

// The same selection as `whereSql`, in memory: a processed block's items
export function matches(item: RoutedItem, filter: Filter, resolution: Resolution = NO_RESOLUTION): boolean {
  if (isEmptyFilter(filter)) return true
  const e = entryGiven(filter)
  const c = corporationGiven(filter)
  if (
    (e || c) &&
    (!e || entryMatches(item, filter, resolution)) &&
    (!c || corporationMatches(item, filter, resolution))
  ) {
    return true
  }
  if (filter.exchangeIds && item.exchangeId !== null && filter.exchangeIds.includes(item.exchangeId.toLowerCase())) {
    return true
  }
  if (filter.accounts) {
    const wanted = new Set(filter.accounts)
    if (intersects(item.accounts, wanted)) return true
  }
  return networkOn(filter) && inNetwork(item)
}

// SQL

interface Fragment {
  sql: string
  bindings: unknown[]
}

const T = 'activity_items'

const quoteElement = (v: string): string => `"${v.replace(/\\/g, '\\\\').replace(/"/g, '\\"')}"`
const pgArray = (values: string[]): string => `{${values.map(quoteElement).join(',')}}`

const orOf = (parts: Fragment[]): Fragment => ({
  sql: parts.length === 0 ? 'false' : `(${parts.map((p) => p.sql).join(' OR ')})`,
  bindings: parts.flatMap((p) => p.bindings),
})

const andOf = (parts: Fragment[]): Fragment => ({
  sql: `(${parts.map((p) => p.sql).join(' AND ')})`,
  bindings: parts.flatMap((p) => p.bindings),
})

function entryFragment(filter: Filter, res: Resolution): Fragment {
  const parts: Fragment[] = []
  if (filter.vsIds?.length) {
    parts.push({ sql: `${T}.vs_ids && ?::int8[]`, bindings: [pgArray(filter.vsIds)] })
  }
  if (res.vsOwners.length) {
    parts.push({
      sql: `(${T}.corp_all AND EXISTS (SELECT 1 FROM jsonb_to_recordset(?::jsonb) AS o(corporation int8, lo int8) WHERE o.corporation = ANY(${T}.corporation_ids) AND ${T}.height >= o.lo))`,
      bindings: [JSON.stringify(res.vsOwners.map((o) => ({ corporation: o.corporation, lo: o.from })))],
    })
  }
  if (res.vidRows.length) {
    const rows = res.vidRows.map((r) => ({
      ref: r.ref,
      entry: r.entry,
      lo: r.from,
      hi: r.to,
      oc: r.owner?.corporation ?? null,
      ol: r.owner?.from ?? null,
    }))
    parts.push({
      sql: `EXISTS (SELECT 1 FROM jsonb_to_recordset(?::jsonb) AS r(ref int8, entry int8, lo int8, hi int8, oc int8, ol int8) WHERE r.ref = ANY(${T}.vid_refs) OR (r.lo <= ${T}.height AND (r.hi IS NULL OR ${T}.height <= r.hi) AND (${T}.vs_ids @> ARRAY[r.entry] OR (${T}.corp_all AND r.oc = ANY(${T}.corporation_ids) AND ${T}.height >= r.ol))))`,
      bindings: [JSON.stringify(rows)],
    })
  }
  return orOf(parts)
}

function corporationFragment(filter: Filter, res: Resolution): Fragment {
  const wanted = corporationSet(filter)
  const parts: Fragment[] = []
  if (wanted.length) {
    parts.push({ sql: `${T}.corporation_id = ANY(?::text[])`, bindings: [pgArray(wanted)] })
    parts.push({ sql: `${T}.corporation_ids && ?::int8[]`, bindings: [pgArray(wanted)] })
  }
  if (res.corporationEntries.length) {
    parts.push({ sql: `${T}.vs_ids && ?::int8[]`, bindings: [pgArray(res.corporationEntries)] })
  }
  return orOf(parts)
}

// The condition of a filter over `activity_items`; null when every event matches
export function filterCondition(filter: Filter, resolution: Resolution = NO_RESOLUTION): Fragment | null {
  if (isEmptyFilter(filter)) return null
  const branches: Fragment[] = []
  if (entryGiven(filter)) branches.push(entryFragment(filter, resolution))
  if (corporationGiven(filter)) branches.push(corporationFragment(filter, resolution))
  const parts: Fragment[] = []
  if (branches.length) parts.push(andOf(branches))
  if (filter.exchangeIds?.length) {
    parts.push({ sql: `lower(${T}.exchange_id) = ANY(?::text[])`, bindings: [pgArray(filter.exchangeIds)] })
  }
  if (filter.accounts?.length) {
    parts.push({ sql: `${T}.accounts && ?::text[]`, bindings: [pgArray(filter.accounts)] })
  }
  if (networkOn(filter)) {
    parts.push({ sql: `(cardinality(${T}.vs_ids) = 0 AND NOT ${T}.corp_all)`, bindings: [] })
  }
  return orOf(parts)
}

// A `where` callback: no event above the response block, and the selection of the filter
export const whereSql =
  (filter: Filter, responseHeight: number, resolution: Resolution = NO_RESOLUTION) =>
  (query: Knex.QueryBuilder): void => {
    query.where(`${T}.height`, '<=', responseHeight)
    const condition = filterCondition(filter, resolution)
    if (condition) query.whereRaw(condition.sql, condition.bindings as Knex.RawBinding[])
  }
