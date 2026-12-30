import { CircuitBreaker } from './breaker'
import { DEFAULT_PROXY_CONCURRENCY } from './config'
import type { Deadline } from './deadline'
import { LruCache } from './lru'
import { callWithTimeout, fetchTransport, type Transport } from './transport'

export interface ProxySegment {
  chainId: string
  initialHeight: number
}

export interface ProxyClientOptions {
  segmentFor: (height: number) => ProxySegment | undefined
  urls: Record<string, string>
  processedHeight: () => number
  transport?: Transport
  timeoutMs?: number
  concurrency?: number
  cacheSize?: number
  breakerThreshold?: number
  breakerCooldownMs?: number
  earliestCacheMs?: number
  now?: () => number
}

export interface NotFound {
  notFound: true
  message: string
}

export const HEIGHT_HEADER = 'x-cosmos-block-height'

type Outcome =
  | { kind: 'ok'; body: string }
  | { kind: 'notFound'; message: string }
  | { kind: 'invalid'; message: string }
  | { kind: 'error'; message: string }
  | { kind: 'skipped' }

const GRPC_NOT_FOUND = 5
const GRPC_INVALID_ARGUMENT = 3
const LOWEST_HEIGHT = /lowest height is (\d+)/
// a state query below the retained range (sdk code 38), or below the first block of a chain that restarted
const PRUNED = /version does not exist|failed to load state at height/i
// the node answered and just has no such block or entry (feegrant answers a missing grant with HTTP 500 code 13); no health signal
const NODE_ANSWERED =
  /lowest height is|height in the future|invalid height|version does not exist|failed to load state at height|less than or equal to the current blockchain height|collections: not found/i

// the node cannot serve the height itself, as opposed to refusing the request
const HEIGHT_UNAVAILABLE =
  /lowest height is|height in the future|invalid height|version does not exist|failed to load state at height|less than or equal to the current blockchain height/i

// What the node said to a request: the body, a refusal of the request (NotFound, InvalidArgument) with its message, or
// no usable answer (down, slow, pruned, skipped)
export type NodeAnswer<T> =
  | { kind: 'ok'; body: T }
  | { kind: 'notFound'; message: string }
  | { kind: 'invalid'; message: string }
  | { kind: 'unavailable' }

export function parseLowestHeight(message: string): number | null {
  const m = LOWEST_HEIGHT.exec(message)
  return m ? Number(m[1]) : null
}

function messageOf(body: string): string {
  try {
    const j = JSON.parse(body) as { message?: unknown }
    if (typeof j?.message === 'string') return j.message
  } catch {
    // not JSON
  }
  return body.slice(0, 300)
}

function grpcCode(body: string): number | null {
  try {
    const j = JSON.parse(body) as { code?: unknown }
    return typeof j?.code === 'number' ? j.code : null
  } catch {
    return null
  }
}

const parsed = <T>(body: string): { value: T } | null => {
  try {
    return { value: JSON.parse(body) as T }
  } catch {
    return null
  }
}

class Semaphore {
  private active = 0
  private waiters: Array<() => void> = []

  constructor(private max: number) {}

  async acquire(): Promise<void> {
    if (this.active < this.max) {
      this.active++
      return
    }
    await new Promise<void>((resolve) => this.waiters.push(resolve))
  }

  release(): void {
    const next = this.waiters.shift()
    if (next) next()
    else this.active--
  }
}

export class ProxyClient {
  private transport: Transport
  private timeoutMs: number
  private now: () => number
  private sem: Semaphore
  // node calls in flight at once
  readonly concurrency: number
  private cache: LruCache<string>
  private flights = new Map<string, Promise<Outcome>>()
  private breakers = new Map<string, CircuitBreaker>()
  private breakerThreshold: number
  private breakerCooldownMs: number
  private earliest = new Map<number, { at: number; value: Promise<number | null> }>()
  private earliestCacheMs: number

  constructor(private opts: ProxyClientOptions) {
    this.transport = opts.transport ?? fetchTransport
    this.timeoutMs = opts.timeoutMs ?? 2000
    this.now = opts.now ?? Date.now
    this.concurrency = Math.max(1, opts.concurrency ?? DEFAULT_PROXY_CONCURRENCY)
    this.sem = new Semaphore(this.concurrency)
    this.cache = new LruCache(opts.cacheSize ?? 10000)
    this.breakerThreshold = opts.breakerThreshold ?? 5
    this.breakerCooldownMs = opts.breakerCooldownMs ?? 10000
    this.earliestCacheMs = opts.earliestCacheMs ?? 5 * 60 * 1000
  }

  async get<T>(route: string, height: number, opts: { deadline?: Deadline } = {}): Promise<T | null> {
    const out = await this.request(route, height, opts.deadline)
    return out.kind === 'ok' ? (parsed<T>(out.body)?.value ?? null) : null
  }

  async getOrNotFound<T>(
    route: string,
    height: number,
    opts: { deadline?: Deadline } = {}
  ): Promise<T | NotFound | null> {
    const out = await this.request(route, height, opts.deadline)
    if (out.kind === 'ok') return parsed<T>(out.body)?.value ?? null
    if (out.kind === 'notFound') return { notFound: true, message: out.message }
    return null
  }

  async answer<T>(route: string, height: number, opts: { deadline?: Deadline } = {}): Promise<NodeAnswer<T>> {
    const out = await this.request(route, height, opts.deadline)
    if (out.kind === 'ok') {
      const body = parsed<T>(out.body)
      return body ? { kind: 'ok', body: body.value } : { kind: 'unavailable' }
    }
    if (out.kind === 'notFound' || out.kind === 'invalid') return { kind: out.kind, message: out.message }
    return { kind: 'unavailable' }
  }

  // first height the node answers for: `initialHeight`, the node's lowest height, or null when unknown;
  // `latestHeight` bounds the search on a pruned node
  earliestProxyHeight(initialHeight: number, latestHeight?: () => Promise<number | null>): Promise<number | null> {
    const hit = this.earliest.get(initialHeight)
    if (hit && this.now() - hit.at < this.earliestCacheMs) return hit.value
    const value = this.probeEarliest(initialHeight, latestHeight)
    this.earliest.set(initialHeight, { at: this.now(), value })
    return value
  }

  private async probeEarliest(
    initialHeight: number,
    latestHeight?: () => Promise<number | null>
  ): Promise<number | null> {
    const out = await this.request('/td/v1/params', initialHeight)
    if (out.kind === 'ok') return initialHeight
    if (out.kind !== 'error') return null
    const lowest = parseLowestHeight(out.message)
    if (lowest !== null) return lowest
    if (!PRUNED.test(out.message) || !latestHeight) return null
    return this.searchEarliest(initialHeight, latestHeight)
  }

  // Binary search for the first retained state in (initialHeight, latest]; retention is monotone
  private async searchEarliest(
    initialHeight: number,
    latestHeight: () => Promise<number | null>
  ): Promise<number | null> {
    const latest = await latestHeight()
    if (latest === null || latest <= initialHeight) return null
    if ((await this.retained(latest)) !== true) return null
    let missing = initialHeight
    let held = latest
    while (held - missing > 1) {
      const mid = missing + Math.floor((held - missing) / 2)
      const answer = await this.retained(mid)
      if (answer === null) return null
      if (answer) held = mid
      else missing = mid
    }
    return held
  }

  // null when the node gave no usable answer
  private async retained(height: number): Promise<boolean | null> {
    const out = await this.request('/td/v1/params', height)
    if (out.kind === 'ok') return true
    if (out.kind === 'error' && PRUNED.test(out.message)) return false
    return null
  }

  private breakerFor(baseUrl: string): CircuitBreaker {
    let b = this.breakers.get(baseUrl)
    if (!b) {
      b = new CircuitBreaker({ threshold: this.breakerThreshold, cooldownMs: this.breakerCooldownMs, now: this.now })
      this.breakers.set(baseUrl, b)
    }
    return b
  }

  private async request(route: string, height: number, deadline?: Deadline): Promise<Outcome> {
    if (deadline?.expired()) return { kind: 'skipped' }
    const segment = this.opts.segmentFor(height)
    const baseUrl = segment ? this.opts.urls[segment.chainId] : undefined
    if (!baseUrl) return { kind: 'skipped' }

    const key = `${baseUrl}|${height}|${route}`
    const cached = this.cache.get(key)
    if (cached !== undefined) return { kind: 'ok', body: cached }

    // concurrent callers of one (route, height) share an answer; a failed or skipped one is not shared
    const flight = this.flights.get(key)
    if (flight) {
      const out = await this.waitFor(flight, deadline)
      if (out.kind === 'ok' || out.kind === 'notFound') return out
      if (deadline?.expired()) return { kind: 'skipped' }
    }
    const own = this.fetchOnce(key, baseUrl, route, height, deadline)
    if (!flight) {
      this.flights.set(key, own)
      own.then(
        () => this.flights.delete(key),
        () => this.flights.delete(key)
      )
    }
    return own
  }

  private async waitFor(flight: Promise<Outcome>, deadline?: Deadline): Promise<Outcome> {
    if (!deadline) return flight
    let timer: ReturnType<typeof setTimeout> | undefined
    const expiry = new Promise<Outcome>((resolve) => {
      timer = setTimeout(() => resolve({ kind: 'skipped' }), deadline.remainingMs())
    })
    try {
      return await Promise.race([flight, expiry])
    } finally {
      clearTimeout(timer)
    }
  }

  private async fetchOnce(
    key: string,
    baseUrl: string,
    route: string,
    height: number,
    deadline?: Deadline
  ): Promise<Outcome> {
    const breaker = this.breakerFor(baseUrl)
    await this.sem.acquire()
    try {
      if (deadline?.expired()) return { kind: 'skipped' }
      if (!breaker.allow()) return { kind: 'skipped' }
      const timeout = deadline ? Math.min(this.timeoutMs, deadline.remainingMs()) : this.timeoutMs
      const out = await this.call(baseUrl, route, height, timeout, breaker)
      if (out.kind === 'ok' && height < this.opts.processedHeight()) this.cache.set(key, out.body)
      return out
    } finally {
      this.sem.release()
    }
  }

  private async call(
    baseUrl: string,
    route: string,
    height: number,
    timeoutMs: number,
    breaker: CircuitBreaker
  ): Promise<Outcome> {
    let status: number
    let body: string
    try {
      ;({ status, body } = await callWithTimeout(
        this.transport,
        baseUrl + route,
        { [HEIGHT_HEADER]: String(height) },
        timeoutMs
      ))
    } catch (e) {
      breaker.failure()
      return { kind: 'error', message: (e as Error).message }
    }
    if (status >= 200 && status < 300) {
      try {
        JSON.parse(body)
      } catch {
        breaker.failure()
        return { kind: 'error', message: 'invalid JSON' }
      }
      breaker.success()
      return { kind: 'ok', body }
    }
    const message = messageOf(body)
    if (status === 404 || grpcCode(body) === GRPC_NOT_FOUND) {
      breaker.success()
      return { kind: 'notFound', message }
    }
    if ((status === 400 || grpcCode(body) === GRPC_INVALID_ARGUMENT) && !HEIGHT_UNAVAILABLE.test(message)) {
      breaker.success()
      return { kind: 'invalid', message }
    }
    if (NODE_ANSWERED.test(message)) breaker.success()
    else breaker.failure()
    return { kind: 'error', message }
  }
}
