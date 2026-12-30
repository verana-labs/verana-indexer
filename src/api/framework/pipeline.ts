import { Buffer } from 'node:buffer'
import type { IncomingMessage, ServerResponse } from 'node:http'
import type { Knex } from 'knex'
import { createDeadline } from '../../core/proxy'
import type { Db, Logger } from '../../core/types'
import { type CorsSettings, originAllowed } from '../../services/api/cors_settings'
import type { ApiConfig } from '../config'
import { finalizeBody, serialize } from './envelope'
import {
  ApiError,
  badRequest,
  DeadlineError,
  methodNotAllowed,
  notFound,
  payloadTooLarge,
  problemOf,
  toApiError,
} from './errors'
import { resolveView } from './height'
import { decodeQueryComponent, parseQuery } from './params'
import type { RouteTable } from './registry'
import { type HttpMethod, type ParsedRequest, parseRequest, RawBody, type Route, type RouteCtx } from './route'
import { type ApiState, gate, readApiStateGuarded, type StateCache, statusHeaders } from './state'

export interface PipelineDeps {
  db: Db
  clock: () => Date
  table: RouteTable
  proxy: unknown
  config: ApiConfig
  log: Logger
  state: StateCache
}

const JSON_TYPE = 'application/json'
const PROBLEM_TYPE = 'application/problem+json'
const EXPOSED = [
  'X-Indexer-Status',
  'X-Crawling-Status',
  'X-Crawling-Reason',
  'X-Crawling-Error',
  'X-Crawling-Stopped-At',
  'Retry-After',
].join(', ')

export function corsHeaders(settings: CorsSettings | undefined, origin: string | undefined): Record<string, string> {
  if (!settings) return {}
  const headers: Record<string, string> = { 'Access-Control-Expose-Headers': EXPOSED }
  if (settings.origin === '*') headers['Access-Control-Allow-Origin'] = '*'
  else {
    headers.Vary = 'Origin'
    if (origin && originAllowed(settings, origin)) headers['Access-Control-Allow-Origin'] = origin
  }
  return headers
}

// Writes one response: CORS, the status headers of a /v5 request, then the body
class Responder {
  state: ApiState | null = null
  // the request body was still arriving when the deadline passed: the socket is destroyed after the answer
  cut = false
  private readonly cors: Record<string, string>

  constructor(
    private readonly deps: PipelineDeps,
    private readonly req: IncomingMessage,
    private readonly res: ServerResponse
  ) {
    this.cors = corsHeaders(deps.config.cors, req.headers.origin)
  }

  send(status: number, type: string, payload: string, extra: Record<string, string> = {}): void {
    if (this.res.headersSent || this.res.writableEnded) return
    const headers = {
      ...this.cors,
      ...(this.state ? statusHeaders(this.state) : {}),
      'Content-Type': type,
      'Content-Length': String(Buffer.byteLength(payload)),
      ...extra,
    }
    this.res.writeHead(status, headers)
    this.res.end(payload)
    if (status === 413) this.res.once('finish', () => dropBody(this.req, bodyLimit(this.deps, this.req)))
    else if (this.cut) this.res.once('finish', () => this.req.destroy())
  }

  ok(text: string, type: string = JSON_TYPE): void {
    this.send(200, type, text)
  }

  fail(error: unknown, path: string): void {
    const api = toApiError(error, this.deps.config.retryAfterSeconds)
    if (api.status === 500 || !(error instanceof ApiError)) {
      this.deps.log.error('request failed', { path, error: error instanceof Error ? error.message : String(error) })
    }
    const extra: Record<string, string> = { ...api.headers }
    if (api.retryAfterSeconds !== null) extra['Retry-After'] = String(api.retryAfterSeconds)
    this.send(api.status, PROBLEM_TYPE, JSON.stringify(problemOf(api.status, api.detail)), extra)
  }

  // `methods`: those of the route the path names, when it names one
  preflight(methods: string[] | null): void {
    const settings = this.deps.config.cors
    if (!settings) throw methodNotAllowed('GET')
    const asked = this.req.headers['access-control-request-headers']
    const allowed = methods === null ? settings.methods : settings.methods.filter((m) => methods.includes(m))
    this.cors['Access-Control-Allow-Methods'] = allowed.join(', ')
    this.cors['Access-Control-Allow-Headers'] =
      typeof asked === 'string' && asked ? asked : 'At-Block-Height, Content-Type'
    this.cors['Access-Control-Max-Age'] = '600'
    if (this.res.headersSent || this.res.writableEnded) return
    this.res.writeHead(204, { ...this.cors, 'Content-Length': '0' })
    this.res.end()
  }
}

// A deadline over the whole request, from `startedAt`: the work is abandoned (and its queries cancelled) when it passes
async function withDeadline<T>(
  deps: PipelineDeps,
  run: (signal: AbortSignal, deadlineAt: number) => Promise<T>,
  startedAt: number
): Promise<T> {
  const controller = new AbortController()
  const deadlineAt = startedAt + deps.config.requestTimeoutMs
  let timer: ReturnType<typeof setTimeout> | undefined
  const expired = new Promise<never>((_, reject) => {
    timer = setTimeout(
      () => {
        controller.abort()
        reject(new DeadlineError(deps.config.retryAfterSeconds))
      },
      Math.max(0, deadlineAt - Date.now())
    )
  })
  const work = run(controller.signal, deadlineAt)
  work.catch(() => undefined)
  try {
    return await Promise.race([work, expired])
  } finally {
    clearTimeout(timer)
  }
}

const live = (signal: AbortSignal, retryAfterSeconds: number): void => {
  if (signal.aborted) throw new DeadlineError(retryAfterSeconds)
}

interface Answer {
  text: string
  type: string
}

// State gate, parameters, snapshot, view, handler, envelope
async function execute(
  deps: PipelineDeps,
  route: Route,
  req: IncomingMessage,
  queryText: string,
  segments: string[],
  bodyText: string | null,
  out: Responder,
  signal: AbortSignal,
  deadlineAt: number
): Promise<Answer> {
  const retry = deps.config.retryAfterSeconds
  const beating = () => ({ nowMs: deps.clock().getTime(), blockIntervalMs: deps.config.blockIntervalMs })
  const cached = await deps.state.get()
  out.state = cached
  gate(cached, { whenStopped: route.whenStopped, retryAfterSeconds: retry })

  const heightHeader = route.atBlockHeight ? req.headersDistinct['at-block-height'] : undefined
  let parsed: ParsedRequest
  try {
    const queryCap = Math.min(route.maxQueryBytes ?? deps.config.maxQueryBytes, deps.config.maxQueryBytes)
    if (Buffer.byteLength(queryText) > queryCap) throw badRequest('the query string is too long')
    const body = bodyText === null || route.rawBody ? null : parseBodyObject(bodyText)
    parsed = parseRequest(
      route,
      parseQuery(queryText),
      heightHeader?.[0] ?? null,
      decodedSegments(route, segments),
      body
    )
  } catch (error) {
    // the cached state may be stale: 503 comes before 400
    const fresh = await readApiStateGuarded(deps.db, retry, beating)
    out.state = fresh
    gate(fresh, { whenStopped: route.whenStopped, retryAfterSeconds: retry })
    throw error
  }
  const { params, page } = parsed

  const trx = await (deps.db as Knex).transaction({ isolationLevel: 'repeatable read', readOnly: true })
  let closed = false
  const release = async (): Promise<void> => {
    if (closed) return
    closed = true
    await trx.commit()
  }
  // past the deadline the transaction ends, so that the next statement of the handler fails
  const abandon = (): void => {
    if (closed) return
    closed = true
    void trx.rollback().catch(() => undefined)
  }
  signal.addEventListener('abort', abandon, { once: true })
  try {
    live(signal, retry)
    const fresh = await readApiStateGuarded(trx, retry, beating, Math.max(1, Math.floor(deadlineAt - Date.now())))
    out.state = fresh
    gate(fresh, { whenStopped: route.whenStopped, retryAfterSeconds: retry })
    const view = resolveView(fresh, heightHeader)
    const ctx: RouteCtx = {
      params,
      page,
      height: view.height,
      view,
      segment: view.segment,
      state: fresh,
      db: trx,
      clock: deps.clock,
      proxy: deps.proxy,
      config: deps.config,
      signal,
      deadline: createDeadline(Math.floor(Math.max(0, deadlineAt - Date.now()) / 2)),
      deadlineAt,
      log: deps.log,
      headers: req.headers,
      bodyText: route.rawBody ? bodyText : null,
      release,
    }
    const body = await route.handler(ctx)
    live(signal, retry)
    const answer: Answer =
      body instanceof RawBody
        ? { text: body.text, type: body.type }
        : { text: serialize(finalizeBody(route, body, view)), type: JSON_TYPE }
    await release()
    return answer
  } catch (error) {
    if (!closed) await trx.rollback().catch(() => undefined)
    throw error
  }
}

// The template segments percent-decoded once; the literal ones are as matched
function decodedSegments(route: Route, segments: string[]): string[] {
  const out = [...segments]
  for (const p of route.pathParams) out[p.index] = decodeQueryComponent(segments[p.index].replace(/\+/g, '%2B'))
  return out
}

const splitUrl = (url: string): { path: string; query: string } => {
  const at = url.indexOf('?')
  return at < 0 ? { path: url, query: '' } : { path: url.slice(0, at), query: url.slice(at + 1) }
}

// After a 413 the client may still be sending: read and discard up to `limit` more bytes, so it can read the answer,
// then drop the connection
const DROP_WAIT_MS = 5000
function dropBody(req: IncomingMessage, limit: number): void {
  if (req.destroyed) return
  let seen = 0
  const timer = setTimeout(() => req.destroy(), DROP_WAIT_MS)
  timer.unref()
  req.once('close', () => clearTimeout(timer))
  req.on('data', (chunk: Buffer) => {
    seen += chunk.length
    if (seen > limit) req.destroy()
  })
  req.once('end', () => req.destroy())
  if (req.readableEnded) req.destroy()
  else req.resume()
}

const bodyLimit = (deps: PipelineDeps, req: IncomingMessage): number =>
  req.method === 'POST' ? deps.config.maxBodyBytes : deps.config.maxGetBodyBytes

// A GET body is never read; one over the limit is refused
function guardBody(deps: PipelineDeps, req: IncomingMessage, out: Responder, path: string): void {
  const max = deps.config.maxGetBodyBytes
  if (Number(req.headers['content-length'] ?? 0) > max) throw payloadTooLarge()
  let seen = 0
  req.on('data', (chunk: Buffer) => {
    seen += chunk.length
    if (seen > max) out.fail(payloadTooLarge(), path)
  })
}

// The whole body of a POST, at most the limit and before the request deadline; the rest of an oversized body is dropped,
// not read into memory
function readBody(deps: PipelineDeps, req: IncomingMessage, out: Responder, signal: AbortSignal): Promise<string> {
  const max = deps.config.maxBodyBytes
  if (Number(req.headers['content-length'] ?? 0) > max) return Promise.reject(payloadTooLarge())
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = []
    let seen = 0
    let over = false
    let done = false
    const cut = (): void => {
      if (done || over) return
      done = true
      out.cut = true
      chunks.length = 0
      reject(new DeadlineError(deps.config.retryAfterSeconds))
    }
    if (signal.aborted) cut()
    else signal.addEventListener('abort', cut, { once: true })
    req.on('data', (chunk: Buffer) => {
      seen += chunk.length
      if (over || done) return
      if (seen > max) {
        over = true
        chunks.length = 0
        reject(payloadTooLarge())
        return
      }
      chunks.push(chunk)
    })
    req.on('end', () => {
      if (over || done) return
      done = true
      signal.removeEventListener('abort', cut)
      resolve(Buffer.concat(chunks).toString('utf8'))
    })
    req.on('error', reject)
    req.on('aborted', () => reject(new Error('the request was aborted')))
  })
}

// The body is JSON whatever its Content-Type says, and an object
function parseBodyObject(text: string): Record<string, unknown> {
  let value: unknown
  try {
    value = JSON.parse(text)
  } catch {
    throw badRequest('the body is not valid JSON')
  }
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw badRequest('the body must be a JSON object')
  }
  return value as Record<string, unknown>
}

const allowOf = (deps: PipelineDeps, route: Route): string =>
  [...route.methods, ...(deps.config.cors ? ['OPTIONS'] : [])].join(', ')

async function run(deps: PipelineDeps, req: IncomingMessage, out: Responder, path: string, queryText: string) {
  const startedAt = Date.now()
  const method = req.method ?? 'GET'
  const route = deps.table.match(path)?.route
  if (method === 'OPTIONS') return out.preflight(route ? [...route.methods, 'OPTIONS'] : null)
  if (path === '/health') {
    if (method !== 'GET') throw methodNotAllowed('GET')
    return out.ok(JSON.stringify({ status: 'ok' }))
  }
  if (path === '/v5' || path.startsWith('/v5/')) {
    out.state = await withDeadline(deps, () => deps.state.get().catch(() => null), startedAt)
  }
  const found = deps.table.match(path)
  if (!found) {
    if (method !== 'GET' && method !== 'POST') throw methodNotAllowed(deps.config.cors ? 'GET, OPTIONS' : 'GET')
    throw notFound('no such method')
  }
  if (!found.route.methods.includes(method as HttpMethod)) throw methodNotAllowed(allowOf(deps, found.route))
  if (method !== 'POST') guardBody(deps, req, out, path)
  const answer = await withDeadline(
    deps,
    async (signal, deadlineAt) => {
      const bodyText = method === 'POST' ? await readBody(deps, req, out, signal) : null
      return execute(deps, found.route, req, queryText, found.segments, bodyText, out, signal, deadlineAt)
    },
    startedAt
  )
  out.ok(answer.text, answer.type)
}

export function createRequestHandler(deps: PipelineDeps): (req: IncomingMessage, res: ServerResponse) => void {
  return (req, res) => {
    const out = new Responder(deps, req, res)
    const { path, query } = splitUrl(req.url ?? '/')
    run(deps, req, out, path, query).catch((error) => out.fail(error, path))
  }
}
