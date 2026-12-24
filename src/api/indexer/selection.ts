import type { Knex } from 'knex'
import type { ActivityItem, Db } from '../../core/types'
import { matchesAt } from '../../modules/vs/account_history'
import {
  applyAfterIdPage,
  LIST_CAP,
  type Page,
  type ParamDef,
  ParseError,
  type Parser,
  param,
  parseAccount,
  parseBoolean,
  parseUint64,
  stringParser,
} from '../framework'
import { INT64_MAX } from '../framework/modified'
import {
  type AccountRow,
  accountRowsOf,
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
  // lower case bech32
  vsAccounts?: string[]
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

export const VS_ACCOUNTS_CAP = 10_000

const idElement: Parser<string> = (raw) => parseUint64(raw).toString()
const vidElement: Parser<string> = stringParser(2048)
const exchangeElement: Parser<string> = (raw) => stringParser(256)(raw).toLowerCase()
// A client sends the same long list again and again: the accounts parsed are kept
const MAX_PARSED_ACCOUNTS = 50_000
const parsedAccounts = new Map<string, string>()
const accountElement: Parser<string> = (raw) => {
  const known = parsedAccounts.get(raw)
  if (known !== undefined) return known
  const text = parseAccount(raw).text
  if (parsedAccounts.size >= MAX_PARSED_ACCOUNTS) parsedAccounts.clear()
  parsedAccounts.set(raw, text)
  return text
}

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
  { name: 'vs_accounts', key: 'vsAccounts', element: accountElement, list: true, max: VS_ACCOUNTS_CAP },
  { name: 'corporation_id', key: 'corporationId', element: idElement, list: false },
  { name: 'corporation_ids', key: 'corporationIds', element: idElement, list: true, max: LIST_CAP },
  { name: 'exchange_ids', key: 'exchangeIds', element: exchangeElement, list: true },
  { name: 'accounts', key: 'accounts', element: accountElement, list: true, max: LIST_CAP },
  { name: 'network', key: 'network', list: false },
]

const unique = (values: string[]): string[] => [...new Set(values)]

const storable = (id: string): boolean => BigInt(id) <= INT64_MAX

// An id above 2^63-1 names nothing and does not fit the id columns: it stays in the filter as a name that matches nothing
function withStorableIds(filter: Filter): Filter {
  if (filter.vsIds) filter.vsIds = filter.vsIds.filter(storable)
  if (filter.corporationIds) filter.corporationIds = filter.corporationIds.filter(storable)
  if (filter.corporationId !== undefined && !storable(filter.corporationId)) {
    filter.corporationId = undefined
    filter.corporationIds ??= []
  }
  return filter
}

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
  return withStorableIds(filter)
}

// The filter parameters of a route; `filterOfParams` turns the parsed values into a Filter
export const filterParams = (): ParamDef[] =>
  FIELDS.map((spec) => {
    const parse: Parser<unknown> = (raw: string) => queryValue(spec, raw)
    parse.fromJson = (value: unknown) => subscribeValue(spec, value)
    return param(spec.name, parse)
  })

export function filterOfParams(values: Record<string, unknown>): Filter {
  const filter: Record<string, unknown> = {}
  for (const spec of FIELDS) if (values[spec.name] !== undefined) filter[spec.key] = values[spec.name]
  return withStorableIds(filter as Filter)
}

// `network=false` is the same as no network
const networkOn = (filter: Filter): boolean => filter.network === true

const entryGiven = (f: Filter): boolean => f.vsIds !== undefined || f.vids !== undefined || f.vsAccounts !== undefined
const corporationGiven = (f: Filter): boolean => f.corporationId !== undefined || f.corporationIds !== undefined

export const isEmptyFilter = (f: Filter): boolean =>
  !entryGiven(f) && !corporationGiven(f) && f.exchangeIds === undefined && f.accounts === undefined && !networkOn(f)

const corporationSet = (f: Filter): string[] =>
  unique([...(f.corporationId === undefined ? [] : [f.corporationId]), ...(f.corporationIds ?? [])])

// What the registered resolvers say about the names a filter holds

export interface VidMatch extends VidRow {
  owner: { corporation: string; from: number } | null
}

export interface AccountMatch extends AccountRow {
  owner: { corporation: string; from: number } | null
}

export interface Resolution {
  // owners of the entries named by `vs_ids`
  vsOwners: EntryOwner[]
  // rows of the identifiers named by `vids`, with the owner of each entry
  vidRows: VidMatch[]
  // periods in which an entry held one of `vs_accounts`, with the owner of each entry
  accountRows: AccountMatch[]
  // entries owned by the corporations of the filter
  corporationEntries: string[]
}

export const NO_RESOLUTION: Resolution = { vsOwners: [], vidRows: [], accountRows: [], corporationEntries: [] }

export async function resolveFilter(
  db: Db,
  filter: Filter,
  resolvers: RoutingResolver[] = listRoutingResolvers()
): Promise<Resolution> {
  if (resolvers.length === 0) return NO_RESOLUTION
  const vsOwners = await ownersOf(db, { entries: filter.vsIds }, resolvers)
  const rows = await vidRowsOf(db, { vids: filter.vids }, resolvers)
  const held = await accountRowsOf(db, filter.vsAccounts ?? [], resolvers)
  const entries = unique([...rows.map((r) => r.entry), ...held.map((r) => r.entry)])
  const owners = new Map((await ownersOf(db, { entries }, resolvers)).map((o) => [o.entry, o]))
  const ownerOf = (entry: string) => {
    const o = owners.get(entry)
    return o ? { corporation: o.corporation, from: o.from } : null
  }
  const owned = await ownersOf(db, { corporations: corporationSet(filter) }, resolvers)
  return {
    vsOwners,
    vidRows: rows.map((r) => ({ ...r, owner: ownerOf(r.entry) })),
    accountRows: held.map((r) => ({ ...r, owner: ownerOf(r.entry) })),
    corporationEntries: unique(owned.map((o) => o.entry)),
  }
}

// The resolutions of several filters at once: the names of all of them are read together, in the statements one filter
// would use, and split per filter; each result is the one `resolveFilter` gives that filter alone
export async function resolveFilters(
  db: Db,
  filters: Filter[],
  resolvers: RoutingResolver[] = listRoutingResolvers()
): Promise<Resolution[]> {
  if (resolvers.length === 0) return filters.map(() => NO_RESOLUTION)
  const union = (pick: (f: Filter) => string[] | undefined): string[] => unique(filters.flatMap((f) => pick(f) ?? []))
  const vsOwners = await ownersOf(db, { entries: union((f) => f.vsIds) }, resolvers)
  const rows = await vidRowsOf(db, { vids: union((f) => f.vids) }, resolvers)
  const held = await accountRowsOf(
    db,
    union((f) => f.vsAccounts),
    resolvers
  )
  const entries = unique([...rows.map((r) => r.entry), ...held.map((r) => r.entry)])
  const owners = new Map((await ownersOf(db, { entries }, resolvers)).map((o) => [o.entry, o]))
  const ownerOf = (entry: string) => {
    const o = owners.get(entry)
    return o ? { corporation: o.corporation, from: o.from } : null
  }
  const owned = await ownersOf(db, { corporations: union(corporationSet) }, resolvers)
  return filters.map((filter) => {
    const entryIds = new Set(filter.vsIds)
    const vids = new Set(filter.vids)
    const accounts = new Set(filter.vsAccounts)
    const corporations = new Set(corporationSet(filter))
    return {
      vsOwners: vsOwners.filter((o) => entryIds.has(o.entry)),
      vidRows: rows.filter((r) => vids.has(r.vid)).map((r) => ({ ...r, owner: ownerOf(r.entry) })),
      accountRows: held.filter((r) => accounts.has(r.account)).map((r) => ({ ...r, owner: ownerOf(r.entry) })),
      corporationEntries: unique(owned.filter((o) => corporations.has(o.corporation)).map((o) => o.entry)),
    }
  })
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

interface FilterSets {
  vsIds: Set<string>
  corporations: Set<string>
  exchangeIds: Set<string>
  accounts: Set<string>
}

// Built once per filter, not per event; a filter is not changed after it is parsed
const filterSets = new WeakMap<Filter, FilterSets>()
const setsOf = (filter: Filter): FilterSets => {
  let sets = filterSets.get(filter)
  if (!sets) {
    sets = {
      vsIds: new Set(filter.vsIds),
      corporations: new Set(corporationSet(filter)),
      exchangeIds: new Set(filter.exchangeIds),
      accounts: new Set(filter.accounts),
    }
    filterSets.set(filter, sets)
  }
  return sets
}

const resolvedEntries = new WeakMap<Resolution, Set<string>>()
const entriesOf = (res: Resolution): Set<string> => {
  let entries = resolvedEntries.get(res)
  if (!entries) {
    entries = new Set(res.corporationEntries)
    resolvedEntries.set(res, entries)
  }
  return entries
}

function entryMatches(item: RoutedItem, filter: Filter, res: Resolution): boolean {
  if (intersects(item.vsIds, setsOf(filter).vsIds)) return true
  const corporations = new Set(item.corporationIds)
  const ownedByItem = (o: { corporation: string; from: number } | null): boolean =>
    item.corpAll && o !== null && corporations.has(o.corporation) && item.height >= o.from
  if (res.vsOwners.some((o) => ownedByItem(o))) return true
  const refs = new Set(item.vidRefs)
  const entries = new Set(item.vsIds)
  if (
    res.vidRows.some(
      (r) => refs.has(r.ref) || (inWindow(r, item.height) && (entries.has(r.entry) || ownedByItem(r.owner)))
    )
  ) {
    return true
  }
  return res.accountRows.some((r) => matchesAt(r, item.height) && (entries.has(r.entry) || ownedByItem(r.owner)))
}

function corporationMatches(item: RoutedItem, filter: Filter, res: Resolution): boolean {
  const wanted = setsOf(filter).corporations
  if (item.corporationId !== null && wanted.has(item.corporationId)) return true
  if (intersects(item.corporationIds, wanted)) return true
  return intersects(item.vsIds, entriesOf(res))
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
  if (filter.exchangeIds && item.exchangeId !== null && setsOf(filter).exchangeIds.has(item.exchangeId.toLowerCase())) {
    return true
  }
  if (filter.accounts && intersects(item.accounts, setsOf(filter).accounts)) return true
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

const _andOf = (parts: Fragment[]): Fragment => ({
  sql: `(${parts.map((p) => p.sql).join(' AND ')})`,
  bindings: parts.flatMap((p) => p.bindings),
})

// Limits of a page, applied inside the candidate sets so that a later page does not rebuild what lies before it
export interface Bounds {
  height?: number
  afterId?: string | null
  afterHeight?: string
  // read the events up to this id as rows, instead of looking the values up in the indexes
  through?: string
}

const boundsFragment = (alias: string, bounds: Bounds): Fragment => {
  const sql: string[] = []
  const bindings: unknown[] = []
  if (bounds.height !== undefined) {
    sql.push(`${alias}.height <= ?`)
    bindings.push(bounds.height)
  }
  if (bounds.afterHeight !== undefined) {
    sql.push(`${alias}.height > ?`)
    bindings.push(bounds.afterHeight)
  }
  if (bounds.afterId) {
    sql.push(`${alias}.id > ?`)
    bindings.push(bounds.afterId)
  }
  return { sql: sql.map((p) => ` AND ${p}`).join(''), bindings }
}

// The events of the window of a probe, with the columns the selection reads
const windowRows = (bounds: Bounds): Fragment => {
  const b = boundsFragment('p', bounds)
  return {
    sql: `SELECT p.id, p.height, p.vs_ids, p.vid_refs, p.corp_all, p.corporation_ids, p.accounts, p.exchange_id FROM ${T} p WHERE p.id <= ?${b.sql}`,
    bindings: [bounds.through, ...b.bindings],
  }
}

// The ids of the events whose array column `column` holds a key of `source`: by the GIN index, or, in a probe, by
// unnesting the rows of the window against the listed values
const viaArray = (
  bounds: Bounds,
  source: Fragment,
  column: string,
  key: string,
  options: { where?: string; corpAll?: boolean } = {}
): Fragment => {
  const where = options.where ?? 'true'
  const corpAll = options.corpAll ? 'a.corp_all AND ' : ''
  if (bounds.through !== undefined) {
    const rows = windowRows(bounds)
    return {
      sql: `SELECT a.id FROM (${rows.sql}) a CROSS JOIN LATERAL unnest(a.${column}) AS x(k) JOIN ${source.sql} ON ${key} = x.k WHERE ${corpAll}${where}`,
      bindings: [...rows.bindings, ...source.bindings],
    }
  }
  const a = boundsFragment('a', bounds)
  return {
    sql: `SELECT a.id FROM ${source.sql} JOIN ${T} a ON ${corpAll}a.${column} @> ARRAY[${key}] WHERE ${where}${a.sql}`,
    bindings: [...source.bindings, ...a.bindings],
  }
}

interface Window {
  key: string
  lo: number
  // inclusive, null: open
  hi: number | null
}

const windowsOf = (rows: Window[]): Window[] => {
  const seen = new Map<string, Window>()
  for (const r of rows) seen.set(`${r.key}/${r.lo}/${r.hi}`, r)
  return [...seen.values()]
}

// Rows of int8 values (null: open) as one array per column, so that the planner knows how many rows there are
const tableOf = (alias: string, rows: (string | number | null)[][]): Fragment => ({
  sql: `unnest(${rows[0].map(() => '?::int8[]').join(', ')}) AS ${alias}`,
  bindings: rows[0].map((_, c) => `{${rows.map((row) => (row[c] === null ? 'NULL' : String(row[c]))).join(',')}}`),
})

// Ids of the events an entry filter selects. Every branch starts from the listed values and reaches the events through
// one GIN-indexed array column, so the cost follows the matches and not the table
function entryCandidates(filter: Filter, res: Resolution, bounds: Bounds): Fragment[] {
  const out: Fragment[] = []
  const ids = (values: string[]): Fragment => ({ sql: 'unnest(?::int8[]) AS e(v)', bindings: [pgArray(values)] })
  if (filter.vsIds?.length) out.push(viaArray(bounds, ids(filter.vsIds), 'vs_ids', 'e.v'))
  const refs = unique(res.vidRows.map((r) => r.ref))
  if (refs.length) out.push(viaArray(bounds, ids(refs), 'vid_refs', 'e.v'))
  // an account is held at the end of the event's block or of the block before
  const held = [
    ...res.vidRows.map((r) => ({ key: r.entry, lo: r.from, hi: r.to })),
    ...res.accountRows.map((r) => ({ key: r.entry, lo: r.from, hi: r.until === null ? null : r.until + 1 })),
  ]
  const entries = windowsOf(held)
  const window = 'r.lo <= a.height AND (r.hi IS NULL OR a.height <= r.hi)'
  if (entries.length) {
    const source = tableOf(
      'r(entry, lo, hi)',
      entries.map((r) => [r.key, r.lo, r.hi])
    )
    out.push(viaArray(bounds, source, 'vs_ids', 'r.entry', { where: window }))
  }
  // corporation-wide events count for an entry from the block that created it
  const owned = windowsOf([
    ...res.vsOwners.map((o) => ({ key: o.corporation, lo: o.from, hi: null })),
    ...res.vidRows.flatMap((r) =>
      r.owner ? [{ key: r.owner.corporation, lo: Math.max(r.from, r.owner.from), hi: r.to }] : []
    ),
    ...res.accountRows.flatMap((r) =>
      r.owner
        ? [{ key: r.owner.corporation, lo: Math.max(r.from, r.owner.from), hi: r.until === null ? null : r.until + 1 }]
        : []
    ),
  ])
  if (owned.length) {
    const source = tableOf(
      'r(corporation, lo, hi)',
      owned.map((r) => [r.key, r.lo, r.hi])
    )
    out.push(viaArray(bounds, source, 'corporation_ids', 'r.corporation', { where: window, corpAll: true }))
  }
  return out
}

function corporationFragment(filter: Filter, res: Resolution, alias = T): Fragment {
  const wanted = corporationSet(filter)
  const parts: Fragment[] = []
  if (wanted.length) {
    parts.push({ sql: `${alias}.corporation_id = ANY(?::text[])`, bindings: [pgArray(wanted)] })
    parts.push({ sql: `${alias}.corporation_ids && ?::int8[]`, bindings: [pgArray(wanted)] })
  }
  if (res.corporationEntries.length) {
    parts.push({ sql: `${alias}.vs_ids && ?::int8[]`, bindings: [pgArray(res.corporationEntries)] })
  }
  return orOf(parts)
}

const unionOf = (parts: Fragment[]): Fragment => ({
  sql: parts.map((p) => `(${p.sql})`).join(' UNION '),
  bindings: parts.flatMap((p) => p.bindings),
})

// The condition of a filter over `activity_items`; null when every event matches. The selections that name values are
// ids found through the indexes (`id IN (... UNION ...)`), the others are plain conditions. With `bounds.through` the
// ids are found by reading the events up to that id, which is cheaper when most of them match
export function filterCondition(
  filter: Filter,
  resolution: Resolution = NO_RESOLUTION,
  bounds: Bounds = {}
): Fragment | null {
  if (isEmptyFilter(filter)) return null
  const found: Fragment[] = []
  const direct: Fragment[] = []
  if (entryGiven(filter)) {
    const ids = entryCandidates(filter, resolution, bounds)
    if (ids.length && corporationGiven(filter)) {
      const corporation = corporationFragment(filter, resolution, 't')
      const inner = unionOf(ids)
      const range = bounds.through === undefined ? { sql: '', bindings: [] } : boundsFragment('t', bounds)
      const through = bounds.through === undefined ? '' : ' AND t.id <= ?'
      found.push({
        sql: `SELECT t.id FROM ${T} t WHERE t.id IN (${inner.sql}) AND ${corporation.sql}${through}${range.sql}`,
        bindings: [
          ...inner.bindings,
          ...corporation.bindings,
          ...(bounds.through === undefined ? [] : [bounds.through]),
          ...range.bindings,
        ],
      })
    } else if (ids.length) {
      found.push(unionOf(ids))
    }
  } else if (corporationGiven(filter)) {
    direct.push(corporationFragment(filter, resolution))
  }
  if (filter.exchangeIds?.length) {
    const exchanges = { sql: 'unnest(?::text[]) AS e(v)', bindings: [pgArray(filter.exchangeIds)] }
    if (bounds.through === undefined) {
      const a = boundsFragment('a', bounds)
      found.push({
        sql: `SELECT a.id FROM ${exchanges.sql} JOIN ${T} a ON lower(a.exchange_id) = e.v WHERE true${a.sql}`,
        bindings: [...exchanges.bindings, ...a.bindings],
      })
    } else {
      const rows = windowRows(bounds)
      found.push({
        sql: `SELECT a.id FROM (${rows.sql}) a JOIN ${exchanges.sql} ON lower(a.exchange_id) = e.v`,
        bindings: [...rows.bindings, ...exchanges.bindings],
      })
    }
  }
  if (filter.accounts?.length) {
    const accounts = { sql: 'unnest(?::text[]) AS e(v)', bindings: [pgArray(filter.accounts)] }
    found.push(viaArray(bounds, accounts, 'accounts', 'e.v'))
  }
  if (found.length) {
    const ids = unionOf(found)
    direct.push({ sql: `${T}.id IN (${ids.sql})`, bindings: ids.bindings })
  }
  if (networkOn(filter)) {
    direct.push({ sql: `(cardinality(${T}.vs_ids) = 0 AND NOT ${T}.corp_all)`, bindings: [] })
  }
  return orOf(direct)
}

// A `where` callback: no event above the response block, and the selection of the filter; `through` limits it to the
// events up to that id and has the ids read from them
export const whereSql =
  (
    filter: Filter,
    responseHeight: number,
    resolution: Resolution = NO_RESOLUTION,
    after: { id: bigint | null; height: bigint } | null = null,
    through: bigint | null = null
  ) =>
  (query: Knex.QueryBuilder): void => {
    query.where(`${T}.height`, '<=', responseHeight)
    if (through !== null) query.where(`${T}.id`, '<=', through.toString())
    const condition = filterCondition(filter, resolution, {
      height: responseHeight,
      afterId: after?.id?.toString() ?? null,
      afterHeight: after?.height.toString(),
      through: through?.toString(),
    })
    if (condition) query.whereRaw(condition.sql, condition.bindings as Knex.RawBinding[])
  }

type AfterIdPage = Extract<Page, { kind: 'after-id' }>

// Events a probe reads as rows before the indexes are used: a page of an unselective filter ends within them. The
// first window is a few pages; when it holds some matches, a second one is sized to hold a page of them
const PROBE_MAX = 6_000
const probeStart = (limit: number): number => Math.max(256, limit * 4)

// One page of the events a filter selects, as rows of `activity_items`, ascending by id. The first events after the
// cursor are read and tested against the filter; when they fill the page, or are all there is, that is the page.
// Otherwise the selection is looked up in the indexes, which costs by the matches and not by the table.
export async function selectEventRows(
  db: Db,
  filter: Filter,
  height: number,
  resolution: Resolution,
  page: AfterIdPage,
  start: number = probeStart(page.limit)
): Promise<Record<string, unknown>[]> {
  const after = { id: page.afterId, height: page.afterBlockHeight }
  const columns = { id: `${T}.id`, height: `${T}.height` }
  const read = (through: bigint | null) =>
    applyAfterIdPage(
      db(T)
        .select(`${T}.*`)
        .where(whereSql(filter, height, resolution, after, through)),
      page,
      columns
    ) as unknown as Promise<Record<string, unknown>[]>
  if (isEmptyFilter(filter)) return read(null)
  let size = start
  for (let step = 0; step < 2; step++) {
    // the id that closes a window of `size` events
    const edge = (await applyAfterIdPage(
      db(T).select(columns.id).where(columns.height, '<=', height),
      { ...page, limit: 1 },
      columns
    ).offset(size - 1)) as { id: string }[]
    const rows = await read(edge.length === 0 ? INT64_MAX : BigInt(edge[0].id))
    if (rows.length >= page.limit || edge.length === 0) return rows
    const needed = rows.length === 0 ? Number.POSITIVE_INFINITY : Math.ceil((size * page.limit) / rows.length)
    if (needed > PROBE_MAX) break
    size = Math.min(PROBE_MAX, Math.ceil(needed * 1.5))
  }
  return read(null)
}
