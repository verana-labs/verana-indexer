import type { IncomingHttpHeaders } from 'node:http'
import type { Db, Logger, Segment } from '../../core/types'
import type { ApiConfig } from '../config'
import { badRequest, quote } from './errors'
import type { View } from './height'
import { buildPage, fingerprintOf, type Page, type PageOptions, type PaginationKind, pageParams } from './pagination'
import { type ParamDef, ParseError } from './params'
import type { ApiState } from './state'

// biome-ignore lint/suspicious/noExplicitAny: parsed values are typed by the route that declares them
export type Params = Record<string, any>
export type Body = Record<string, unknown>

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
  log: Logger
  headers: IncomingHttpHeaders
}

export interface RouteDef<P = Params> {
  // /v5/<kebab-case>
  path: string
  params?: ParamDef[]
  // groups of parameters of which at most one may be given
  exclusive?: string[][]
  // a parameter given needs these to be given too
  requires?: Record<string, string[]>
  // takes the At-Block-Height header (default true)
  atBlockHeight?: boolean
  // adds `block_height` to the body (default true)
  echoBlockHeight?: boolean
  pagination?: PaginationKind
  page?: PageOptions
  // registry name of the response object
  response: string
  // answers while the indexer is not running
  whenStopped?: boolean
  handler: (ctx: RouteCtx<P>) => Body | Promise<Body>
}

export interface Route {
  path: string
  atBlockHeight: boolean
  echoBlockHeight: boolean
  pagination: PaginationKind
  page: PageOptions
  response: string
  whenStopped: boolean
  // biome-ignore lint/suspicious/noExplicitAny: the route's own parameter type is erased once defined
  handler: (ctx: RouteCtx<any>) => Body | Promise<Body>
  // every parameter a request may carry, pagination included
  params: ParamDef[]
  exclusive: string[][]
  requires: Record<string, string[]>
}

const PATH = /^\/v5(?:\/[a-z0-9]+(?:-[a-z0-9]+)*)+$/
const NAME = /^[a-z][a-z0-9]*(?:_[a-z0-9]+)*$/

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
  const params = [...(def.params ?? []), ...pageParams(pagination, page)]
  const names = new Set<string>()
  for (const p of params) {
    if (!NAME.test(p.name)) throw new Error(`route ${def.path}: parameter "${p.name}" is not snake_case`)
    if (names.has(p.name)) throw new Error(`route ${def.path}: parameter "${p.name}" is declared twice`)
    names.add(p.name)
    if (p.required && p.default !== undefined) {
      throw new Error(`route ${def.path}: parameter "${p.name}" is required and has a default`)
    }
  }
  const exclusive = def.exclusive ?? []
  const requires = def.requires ?? {}
  for (const name of [...exclusive.flat(), ...Object.keys(requires), ...Object.values(requires).flat()]) {
    if (!names.has(name)) throw new Error(`route ${def.path}: "${name}" in a rule is not a parameter`)
  }
  return {
    path: def.path,
    atBlockHeight: def.atBlockHeight ?? true,
    echoBlockHeight: def.echoBlockHeight ?? true,
    pagination,
    page,
    response: def.response,
    whenStopped: def.whenStopped ?? false,
    handler: def.handler as Route['handler'],
    params,
    exclusive,
    requires,
  }
}

export interface ParsedRequest {
  params: Params
  page: Page
}

// Unknown, exclusive, required and malformed parameters are all 400
export function parseRequest(route: Route, query: Map<string, string>, header: string | null): ParsedRequest {
  const known = new Set(route.params.map((p) => p.name))
  for (const key of query.keys()) {
    if (!known.has(key)) throw badRequest(`unknown parameter ${quote(key)}`)
  }
  for (const group of route.exclusive) {
    const present = group.filter((name) => query.has(name))
    if (present.length > 1) throw badRequest(`parameters ${present.join(' and ')} cannot be combined`)
  }
  for (const [name, needs] of Object.entries(route.requires)) {
    if (!query.has(name)) continue
    const missing = needs.filter((n) => !query.has(n))
    if (missing.length > 0) throw badRequest(`parameter ${name} needs ${missing.join(' and ')}`)
  }
  const params: Params = {}
  for (const def of route.params) {
    const raw = query.get(def.name)
    if (raw === undefined) {
      if (def.required) throw badRequest(`parameter ${def.name} is required`)
      if (def.default !== undefined) params[def.name] = def.default
      continue
    }
    try {
      params[def.name] = def.parse(raw)
    } catch (error) {
      if (error instanceof ParseError) throw badRequest(`parameter ${def.name} ${error.message}`)
      throw error
    }
  }
  const page = buildPage(route.pagination, route.page, params, fingerprintOf(route.path, query, header))
  return { params, page }
}
