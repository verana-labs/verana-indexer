import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import type { Knex } from 'knex'
import { badRequest } from './errors'
import type { View } from './height'
import { INT64_MAX } from './modified'
import {
  DEFAULT_LIMIT,
  type LimitRange,
  limitParser,
  type ParamDef,
  ParseError,
  param,
  parseUint64OrZero,
  stringParser,
} from './params'

export type PaginationKind = 'none' | 'id' | 'sort' | 'after-id'

export type SortType = 'int8' | 'numeric' | 'text'

// A declared sort column; it must never be null. Ties are broken by id in the same direction.
export interface SortColumn {
  name: string
  type: SortType
  // SQL reference when it differs from the name
  column?: string
}

export interface PageOptions {
  limit?: LimitRange
  // id pages accept `sort` (default true)
  sort?: boolean
  // order of id pages without `sort` (default newest first)
  order?: 'asc' | 'desc'
  // kind 'sort'
  sortColumns?: SortColumn[]
  // sort columns of a later version: accepted names, answered with 400
  laterSorts?: string[]
}

export interface NoPage {
  kind: 'none'
}

export interface IdPage {
  kind: 'id'
  limit: number
  minId: bigint | null
  maxId: bigint | null
  descending: boolean
  // max_id is not above min_id: the page is empty
  empty: boolean
}

export interface SortPage {
  kind: 'sort'
  limit: number
  // null: sorted by id
  column: SortColumn | null
  descending: boolean
  minId: bigint | null
  maxId: bigint | null
  cursor: CursorPayload | null
  fingerprint: string
  empty: boolean
}

export interface AfterIdPage {
  kind: 'after-id'
  limit: number
  afterId: bigint | null
  afterBlockHeight: bigint
}

export type Page = NoPage | IdPage | SortPage | AfterIdPage

export interface CursorPayload {
  // column, direction, last sort value, last id, request fingerprint
  c: string
  d: 'a' | 'd'
  k: string
  i: string
  f: string
}

const sha = (text: string): string => createHash('sha256').update(text).digest('hex')

export function encodeCursor(payload: CursorPayload): string {
  const body = Buffer.from(JSON.stringify([1, payload.c, payload.d, payload.k, payload.i, payload.f])).toString(
    'base64url'
  )
  return `${body}.${sha(body).slice(0, 10)}`
}

const CURSOR_VALUE: Record<SortType, RegExp> = {
  int8: /^-?[0-9]{1,19}$/,
  numeric: /^-?[0-9]+(?:\.[0-9]+)?$/,
  text: /^[\s\S]{0,512}$/,
}

export function decodeCursor(token: string, type: SortType): CursorPayload {
  const invalid = badRequest('cursor is not valid')
  const dot = token.lastIndexOf('.')
  if (dot < 0) throw invalid
  const body = token.slice(0, dot)
  if (sha(body).slice(0, 10) !== token.slice(dot + 1)) throw invalid
  let parsed: unknown
  try {
    parsed = JSON.parse(Buffer.from(body, 'base64url').toString('utf8'))
  } catch {
    throw invalid
  }
  if (!Array.isArray(parsed) || parsed.length !== 6 || parsed[0] !== 1) throw invalid
  const [, c, d, k, i, f] = parsed as unknown[]
  if (typeof c !== 'string' || (d !== 'a' && d !== 'd') || typeof k !== 'string' || typeof f !== 'string') throw invalid
  if (typeof i !== 'string' || !/^[1-9][0-9]{0,19}$/.test(i) || BigInt(i) > INT64_MAX) throw invalid
  if (!CURSOR_VALUE[type].test(k)) throw invalid
  if (type === 'int8' && (BigInt(k) > INT64_MAX || BigInt(k) < -INT64_MAX - 1n)) throw invalid
  return { c, d, k, i, f }
}

// What a cursor is bound to: the path, every parameter but `limit` and `cursor`, and the At-Block-Height header
export function fingerprintOf(path: string, query: Map<string, string>, header: string | null): string {
  const pairs = [...query.entries()]
    .filter(([key]) => key !== 'limit' && key !== 'cursor')
    .sort(([a], [b]) => (a < b ? -1 : 1))
  return sha(JSON.stringify([path, pairs, header ?? ''])).slice(0, 16)
}

interface SortValue {
  column: SortColumn | null
  descending: boolean
}

// id, +id, -id and the same for each declared column; `+` must arrive percent-encoded
function sortParser(columns: SortColumn[], later: string[] = []) {
  const byName = new Map(columns.map((c) => [c.name, c]))
  return (raw: string): SortValue => {
    const m = /^([+-]?)([a-z][a-z0-9_]*)$/.exec(raw)
    if (m && later.includes(m[2])) throw new ParseError('is not available in this version')
    if (!m || (m[2] !== 'id' && !byName.has(m[2]))) throw new ParseError('is not a sort the method accepts')
    return { column: m[2] === 'id' ? null : (byName.get(m[2]) as SortColumn), descending: m[1] === '-' }
  }
}

// The parameters a pagination kind adds to a route
export function pageParams(kind: PaginationKind, options: PageOptions): ParamDef[] {
  if (kind === 'none') return []
  const range = options.limit ?? DEFAULT_LIMIT
  const limit = param('limit', limitParser(range), { default: range.default })
  if (kind === 'after-id') {
    return [
      limit,
      param('after_id', parseUint64OrZero),
      param('after_block_height', parseUint64OrZero, { default: BigInt(0) }),
    ]
  }
  const list: ParamDef[] = [limit, param('min_id', parseUint64OrZero), param('max_id', parseUint64OrZero)]
  if (kind === 'sort' || options.sort !== false)
    list.push(param('sort', sortParser(options.sortColumns ?? [], options.laterSorts)))
  if (kind === 'sort') list.push(param('cursor', stringParser(1024)))
  return list
}

const idRange = (minId: bigint | undefined, maxId: bigint | undefined): { empty: boolean } => ({
  empty: minId !== undefined && maxId !== undefined && maxId <= minId,
})

// The page of a request from its parsed parameters
export function buildPage(
  kind: PaginationKind,
  options: PageOptions,
  values: Record<string, unknown>,
  fingerprint: string
): Page {
  if (kind === 'none') return { kind }
  const limit = values.limit as number
  if (kind === 'after-id') {
    return {
      kind,
      limit,
      afterId: (values.after_id as bigint | undefined) ?? null,
      afterBlockHeight: values.after_block_height as bigint,
    }
  }
  const minId = values.min_id as bigint | undefined
  const maxId = values.max_id as bigint | undefined
  const given = values.sort as SortValue | undefined
  const sort: SortValue = given ?? { column: null, descending: (options.order ?? 'desc') === 'desc' }
  const bounds = { minId: minId ?? null, maxId: maxId ?? null, ...idRange(minId, maxId) }
  if (kind === 'id') return { kind, limit, descending: sort.descending, ...bounds }

  const token = values.cursor as string | undefined
  let cursor: CursorPayload | null = null
  if (sort.column === null) {
    if (token !== undefined) throw badRequest('cursor needs a sort column')
  } else {
    if (minId !== undefined || maxId !== undefined) {
      throw badRequest('min_id and max_id cannot be combined with a sort column')
    }
    if (token !== undefined) {
      cursor = decodeCursor(token, sort.column.type)
      if (cursor.f !== fingerprint || cursor.c !== sort.column.name || cursor.d !== (sort.descending ? 'd' : 'a')) {
        throw badRequest('cursor does not match the request')
      }
    }
  }
  return { kind, limit, column: sort.column, descending: sort.descending, cursor, fingerprint, ...bounds }
}

// SQL builders

// The versions of an entry table in force at the response block; the current-version shortcut only when the view allows it
export function atHeight(
  query: Knex.QueryBuilder,
  view: View,
  options: { alias?: string; current?: boolean } = {}
): Knex.QueryBuilder {
  const prefix = options.alias ? `${options.alias}.` : ''
  if (options.current && view.current) return query.whereNull(`${prefix}valid_to`)
  return query
    .where(`${prefix}valid_from`, '<=', view.height)
    .andWhere((b) => b.whereNull(`${prefix}valid_to`).orWhere(`${prefix}valid_to`, '>', view.height))
}

// Rows of an append-only table that exist at the response block
export const upToHeight = (query: Knex.QueryBuilder, heightColumn: string, view: View): Knex.QueryBuilder =>
  query.where(heightColumn, '<=', view.height)

function applyIdRange(query: Knex.QueryBuilder, page: IdPage | SortPage, idColumn: string): Knex.QueryBuilder {
  if (page.empty) return query.whereRaw('false')
  if (page.minId !== null) query.where(idColumn, '>=', page.minId.toString())
  if (page.maxId !== null) query.where(idColumn, '<', page.maxId.toString())
  return query
}

// min_id inclusive, max_id exclusive, ordered by id, at most `limit` rows
export function applyIdPage(query: Knex.QueryBuilder, page: IdPage, idColumn: string): Knex.QueryBuilder {
  applyIdRange(query, page, idColumn)
  return query.orderBy(idColumn, page.descending ? 'desc' : 'asc').limit(page.limit)
}

// Ordered by the declared column then id, `limit` + 1 rows so that the next cursor is known; by id alone when no column
export function applySortPage(query: Knex.QueryBuilder, page: SortPage, idColumn: string): Knex.QueryBuilder {
  const column = page.column
  if (column === null) {
    applyIdRange(query, page, idColumn)
    return query.orderBy(idColumn, page.descending ? 'desc' : 'asc').limit(page.limit)
  }
  const ref = column.column ?? column.name
  const direction = page.descending ? 'desc' : 'asc'
  if (page.cursor) {
    const op = page.descending ? '<' : '>'
    query.whereRaw(`(??, ??) ${op} (?::${column.type}, ?::int8)`, [ref, idColumn, page.cursor.k, page.cursor.i])
  }
  return query
    .orderBy(ref, direction)
    .orderBy(idColumn, direction)
    .limit(page.limit + 1)
}

export interface SortPageRows<T> {
  rows: T[]
  // present when the page is sorted by a column; null after the last page
  next_cursor?: string | null
}

// Cuts the extra row and makes the cursor; an id-sorted page carries no cursor
export function finishSortPage<T>(
  rows: T[],
  page: SortPage,
  read: { id(row: T): string | bigint | number; value(row: T): string }
): SortPageRows<T> {
  const column = page.column
  if (column === null) return { rows }
  if (rows.length <= page.limit) return { rows, next_cursor: null }
  const last = rows[page.limit - 1]
  const next = encodeCursor({
    c: column.name,
    d: page.descending ? 'd' : 'a',
    k: read.value(last),
    i: String(read.id(last)),
    f: page.fingerprint,
  })
  return { rows: rows.slice(0, page.limit), next_cursor: next }
}

// id above after_id and height above after_block_height (both must hold), ascending, at most `limit` rows
export function applyAfterIdPage(
  query: Knex.QueryBuilder,
  page: AfterIdPage,
  columns: { id: string; height: string }
): Knex.QueryBuilder {
  if (page.afterId !== null) query.where(columns.id, '>', page.afterId.toString())
  query.where(columns.height, '>', page.afterBlockHeight.toString())
  return query.orderBy(columns.id, 'asc').limit(page.limit)
}
