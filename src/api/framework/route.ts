import type { IncomingHttpHeaders } from 'node:http'
import type { Deadline } from '../../core/proxy'
import type { Db, Logger, Segment } from '../../core/types'
import type { ApiConfig } from '../config'
import { badRequest, notFound, quote } from './errors'
import type { View } from './height'
import { buildPage, fingerprintOf, type Page, type PageOptions, type PaginationKind, pageParams } from './pagination'
import { type ParamDef, ParseError, type Parser, parseJsonValue, parseUint64, parseUint64OrZero } from './params'
import type { ApiState } from './state'

// biome-ignore lint/suspicious/noExplicitAny: parsed values are typed by the route that declares them
export type Params = Record<string, any>
export type Body = Record<string, unknown>

// A response that is not a JSON object: the text goes out as it is, with this content type and no envelope
export class RawBody {
  constructor(
    readonly text: string,
    readonly type: string
  ) {}
}

// What a handler is given
export interface RouteCtx<P = Params> {
  params: P
  page: Page
  // the response block
  height: number
  view: View
  segment: Segment
  state: ApiState
  // a read-only snapshot: every read of the request sees one state
  db: Db
  clock: () => Date
  proxy: unknown
  config: ApiConfig
  // aborted when the request deadline passes
  signal: AbortSignal
  // half of the request time: past it node calls are skipped and their fields are null
  deadline: Deadline
  // when the request deadline passes, in epoch milliseconds
  deadlineAt: number
  log: Logger
  headers: IncomingHttpHeaders
  // the text of a POST body of a `rawBody` route, else null
  bodyText: string | null
  // ends the snapshot early so the connection is free while a node answers; `db` is unusable after
  release: () => Promise<void>
}

export type HttpMethod = 'GET' | 'POST'

export interface RouteDef<P = Params> {
  // GET by default; a POST route takes the same parameters as a JSON body
  methods?: HttpMethod[]
  // the handler reads the POST body itself (`ctx.bodyText`); the route has no body parameters
  rawBody?: boolean
  // /v5/<kebab-case>; a segment `{name}` takes one path segment, parsed as uint64 unless `pathParams` names a parser
  path: string
  pathParams?: Record<string, Parser<unknown>>
  params?: ParamDef[]
  // parameters of a later version: accepted names, answered with 400
  later?: string[]
  // groups of parameters of which at most one may be given
  exclusive?: string[][]
  // a parameter given needs these to be given too
  requires?: Record<string, string[]>
  // a query string longer than this many bytes is 400, if shorter than the global cap
  maxQueryBytes?: number
  // takes the At-Block-Height header (default true)
  atBlockHeight?: boolean
  // adds `block_height` to the body (default true)
  echoBlockHeight?: boolean
  pagination?: PaginationKind
  page?: PageOptions
  // registry name of the response object; none for a document that is not one
  response?: string
  // answers while the indexer is not running
  whenStopped?: boolean
  handler: (ctx: RouteCtx<P>) => Body | RawBody | Promise<Body | RawBody>
}

// One `{name}` segment of a route path
export interface PathParam {
  name: string
  // index in the path split on `/`
  index: number
  parse: Parser<unknown>
}

export interface Route {
  path: string
  methods: HttpMethod[]
  rawBody: boolean
  // the path split on `/`; a template segment is `{name}`
  segments: string[]
  pathParams: PathParam[]
  later: string[]
  maxQueryBytes: number | null
  atBlockHeight: boolean
  echoBlockHeight: boolean
  pagination: PaginationKind
  page: PageOptions
  response: string | null
  whenStopped: boolean
  // biome-ignore lint/suspicious/noExplicitAny: the route's own parameter type is erased once defined
  handler: (ctx: RouteCtx<any>) => Body | RawBody | Promise<Body | RawBody>
  // every parameter a request may carry, pagination included
  params: ParamDef[]
  exclusive: string[][]
  requires: Record<string, string[]>
}

const LITERAL = '[a-z0-9]+(?:-[a-z0-9]+)*'
const PATH = new RegExp(`^/v5/${LITERAL}(?:/(?:${LITERAL}|\\{[a-z][a-z0-9]*(?:_[a-z0-9]+)*\\}))*$`)
const NAME = /^[a-z][a-z0-9]*(?:_[a-z0-9]+)*$/
const TEMPLATE = /^\{([a-z][a-z0-9]*(?:_[a-z0-9]+)*)\}$/

export function defineRoute<P = Params>(def: RouteDef<P>): Route {
  if (!PATH.test(def.path)) throw new Error(`route ${def.path}: the path must be /v5 and kebab-case`)
  const pagination = def.pagination ?? 'none'
  const page = def.page ?? {}
  if (pagination === 'sort' && !(page.sortColumns?.length ?? 0)) {
    throw new Error(`route ${def.path}: pagination "sort" needs sortColumns`)
  }
  if (pagination !== 'sort' && page.sortColumns?.length) {
    throw new Error(`route ${def.path}: sortColumns need pagination "sort"`)
  }
  const segments = def.path.split('/')
  const pathParams: PathParam[] = []
  segments.forEach((segment, index) => {
    const name = TEMPLATE.exec(segment)?.[1]
    if (name === undefined) return
    if (pathParams.some((p) => p.name === name)) throw new Error(`route ${def.path}: "${name}" is in the path twice`)
    pathParams.push({ name, index, parse: def.pathParams?.[name] ?? parseUint64 })
  })
  for (const name of Object.keys(def.pathParams ?? {})) {
    if (!pathParams.some((p) => p.name === name)) throw new Error(`route ${def.path}: "${name}" is not in the path`)
  }
  const params = [...(def.params ?? []), ...pageParams(pagination, page)]
  const names = new Set<string>()
  for (const p of params) {
    if (pathParams.some((q) => q.name === p.name))
      throw new Error(`route ${def.path}: parameter "${p.name}" is in the path`)
    if (!NAME.test(p.name)) throw new Error(`route ${def.path}: parameter "${p.name}" is not snake_case`)
    if (names.has(p.name)) throw new Error(`route ${def.path}: parameter "${p.name}" is declared twice`)
    names.add(p.name)
    if (p.required && p.default !== undefined) {
      throw new Error(`route ${def.path}: parameter "${p.name}" is required and has a default`)
    }
  }
  const later = def.later ?? []
  for (const name of later) {
    if (!NAME.test(name)) throw new Error(`route ${def.path}: later parameter "${name}" is not snake_case`)
    if (names.has(name) || pathParams.some((q) => q.name === name))
      throw new Error(`route ${def.path}: parameter "${name}" is declared twice`)
  }
  const exclusive = def.exclusive ?? []
  const requires = def.requires ?? {}
  for (const name of [...exclusive.flat(), ...Object.keys(requires), ...Object.values(requires).flat()]) {
    if (!names.has(name)) throw new Error(`route ${def.path}: "${name}" in a rule is not a parameter`)
  }
  const methods = def.methods ?? ['GET']
  if (methods.length === 0) throw new Error(`route ${def.path}: no method`)
  return {
    path: def.path,
    methods,
    rawBody: def.rawBody ?? false,
    segments,
    pathParams,
    later,
    maxQueryBytes: def.maxQueryBytes ?? null,
    atBlockHeight: def.atBlockHeight ?? true,
    echoBlockHeight: def.echoBlockHeight ?? true,
    pagination,
    page,
    response: def.response ?? null,
    whenStopped: def.whenStopped ?? false,
    handler: def.handler as Route['handler'],
    params,
    exclusive,
    requires,
  }
}

const INT64_MAX = BigInt('9223372036854775807')

export interface ParsedRequest {
  params: Params
  page: Page
}

// Unknown, exclusive, required and malformed parameters are all 400; `segments` are the request path split on `/`.
// A POST route reads its parameters from `body` (a parsed JSON object) as well as from the query.
export function parseRequest(
  route: Route,
  query: Map<string, string>,
  header: string | null,
  segments: string[] = route.segments,
  body: Record<string, unknown> | null = null
): ParsedRequest {
  const known = new Set(route.params.map((p) => p.name))
  const later = new Set(route.later)
  const given = new Set(query.keys())
  for (const key of Object.keys(body ?? {})) {
    if (given.has(key)) throw badRequest(`parameter ${key} is given twice`)
    given.add(key)
  }
  for (const key of given) {
    if (later.has(key)) throw badRequest(`parameter ${key} is not available in this version`)
    if (!known.has(key)) throw badRequest(`unknown parameter ${quote(key)}`)
  }
  for (const group of route.exclusive) {
    const present = group.filter((name) => given.has(name))
    if (present.length > 1) throw badRequest(`parameters ${present.join(' and ')} cannot be combined`)
  }
  for (const [name, needs] of Object.entries(route.requires)) {
    if (!given.has(name)) continue
    const missing = needs.filter((n) => !given.has(n))
    if (missing.length > 0) throw badRequest(`parameter ${name} needs ${missing.join(' and ')}`)
  }
  const params: Params = {}
  for (const p of route.pathParams) {
    try {
      params[p.name] = p.parse(segments[p.index])
    } catch (error) {
      if (error instanceof ParseError) throw badRequest(`parameter ${p.name} ${error.message}`)
      throw error
    }
  }
  for (const def of route.params) {
    const inBody = body !== null && Object.hasOwn(body, def.name)
    const raw = query.get(def.name)
    if (raw === undefined && !inBody) {
      if (def.required) throw badRequest(`parameter ${def.name} is required`)
      if (def.default !== undefined) params[def.name] = def.default
      continue
    }
    try {
      params[def.name] = inBody
        ? parseJsonValue(def, (body as Record<string, unknown>)[def.name])
        : def.parse(raw as string)
    } catch (error) {
      if (error instanceof ParseError) throw badRequest(`parameter ${def.name} ${error.message}`)
      throw error
    }
  }
  // an identifier beyond what a counter reaches names nothing
  for (const p of route.pathParams) {
    const value = params[p.name]
    if (typeof value === 'bigint' && value > BigInt(Number.MAX_SAFE_INTEGER)) throw notFound('no such resource')
  }
  // a filter or bound above the stored range matches no row, as its comparison with the top of the range
  for (const def of route.params) {
    const value = params[def.name]
    if (
      (def.parse === parseUint64 || def.parse === parseUint64OrZero) &&
      typeof value === 'bigint' &&
      value > INT64_MAX
    )
      params[def.name] = INT64_MAX
  }
  const fingerprinted = new Map(query)
  for (const [key, value] of Object.entries(body ?? {})) {
    fingerprinted.set(key, typeof value === 'string' ? value : JSON.stringify(value))
  }
  const page = buildPage(route.pagination, route.page, params, fingerprintOf(segments.join('/'), fingerprinted, header))
  return { params, page }
}
