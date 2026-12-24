import { Buffer } from 'node:buffer'
import http from 'node:http'
import type { AddressInfo } from 'node:net'
import type { Db, Logger } from '../core/types'
import type { ApiConfig } from './config'
import { problemOf } from './framework/errors'
import { createRequestHandler } from './framework/pipeline'
import { buildRouteTable } from './framework/registry'
import type { Route } from './framework/route'
import { gate, readApiStateGuarded, readProcessedHeight, StateCache } from './framework/state'
import { attachSubscribe, type SubscribeHub } from './indexer/subscribe'
import { sqlPorts } from './verifiable-trust/sql_ports'
import { attachVtSubscribe, type VtSubscribeHub } from './verifiable-trust/subscribe'

export interface ApiServerOptions {
  db: Db
  clock?: () => Date
  routes?: Route[]
  // the chain proxy handed to handlers as ctx.proxy
  proxy?: unknown
  // builds the proxy from the state cache; used when `proxy` is not given
  proxyFor?: (state: StateCache) => unknown
  config: ApiConfig
  log?: Logger
}

export interface ApiServer {
  server: http.Server
  // what handlers get as ctx.proxy
  proxy: unknown
  // WS /v5/indexer/subscribe
  subscriptions: SubscribeHub
  // WS /v5/verifiable-trust/subscribe
  changes: VtSubscribeHub
  // the indexer state, at most `stateCacheMs` old; W6 reads its ready message from it
  state: StateCache
  listen(port: number, host?: string): Promise<number>
  close(): Promise<void>
  // a block was processed: clears the state cache and calls the listeners
  notifyProcessed(height?: number): void
  // called on every notification, also on one found by the fallback poll; returns the unsubscribe function
  onProcessed(listener: (height: number | null) => void): () => void
}

const noLog: Logger = { debug() {}, info() {}, warn() {}, error() {} }
// A GET with a long query string reaches the pipeline, which answers 400 with the CORS headers; the parser cannot
const MAX_HEADER_BYTES = 1024 * 1024

export function createApiServer(opts: ApiServerOptions): ApiServer {
  const { db, config } = opts
  const clock = opts.clock ?? (() => new Date())
  const log = opts.log ?? noLog
  const table = buildRouteTable(opts.routes ?? [])
  const state = new StateCache(db, clock, config.stateCacheMs, config.retryAfterSeconds, config.blockIntervalMs)
  const listeners = new Set<(height: number | null) => void>()
  const proxy = opts.proxy ?? opts.proxyFor?.(state)
  const handler = createRequestHandler({ db, clock, table, proxy, config, log, state })

  const server = http.createServer({ maxHeaderSize: MAX_HEADER_BYTES }, handler)
  server.on('clientError', (error: NodeJS.ErrnoException, socket) => {
    if (!socket.writable) return
    const status = error.code === 'HPE_HEADER_OVERFLOW' ? 431 : 400
    const payload = JSON.stringify(
      problemOf(status, status === 431 ? 'the request headers are too large' : 'malformed request')
    )
    socket.end(
      `HTTP/1.1 ${status} ${http.STATUS_CODES[status]}\r\nContent-Type: application/problem+json\r\nContent-Length: ${Buffer.byteLength(payload)}\r\nConnection: close\r\n\r\n${payload}`
    )
  })

  const subscriptions = attachSubscribe({
    server,
    db,
    state,
    config,
    onProcessed: (listener) => {
      listeners.add(listener)
      return () => listeners.delete(listener)
    },
    log,
  })

  const changes = attachVtSubscribe({
    server,
    ports: sqlPorts(db),
    config,
    onProcessed: (listener) => {
      listeners.add(listener)
      return () => listeners.delete(listener)
    },
    admit: async () =>
      gate(await readApiStateGuarded(db, config.retryAfterSeconds), {
        whenStopped: false,
        retryAfterSeconds: config.retryAfterSeconds,
      }),
    log,
  })

  const emit = (height: number | null): void => {
    state.invalidate()
    for (const listener of listeners) {
      try {
        listener(height)
      } catch (error) {
        log.error('processed listener failed', { error: error instanceof Error ? error.message : String(error) })
      }
    }
  }

  let known: number | null = null
  let timer: ReturnType<typeof setInterval> | null = null
  let polling = false
  const poll = async (): Promise<void> => {
    if (polling) return
    polling = true
    try {
      const height = await readProcessedHeight(db)
      if (known !== null && height !== known) emit(height)
      known = height
    } catch {
      // the next tick tries again
    } finally {
      polling = false
    }
  }

  return {
    server,
    proxy,
    subscriptions,
    changes,
    state,
    async listen(port, host) {
      await new Promise<void>((resolve, reject) => {
        server.once('error', reject)
        server.listen(port, host, () => {
          server.off('error', reject)
          resolve()
        })
      })
      timer = setInterval(() => void poll(), config.blockIntervalMs)
      timer.unref()
      return (server.address() as AddressInfo).port
    },
    async close() {
      if (timer) clearInterval(timer)
      timer = null
      ;(proxy as { abort?: () => void } | undefined)?.abort?.()
      await subscriptions.close()
      await changes.close()
      await new Promise<void>((resolve) => {
        server.close(() => resolve())
        server.closeAllConnections()
      })
    },
    notifyProcessed(height) {
      if (height !== undefined) known = height
      emit(height ?? null)
    },
    onProcessed(listener) {
      listeners.add(listener)
      return () => listeners.delete(listener)
    },
  }
}
