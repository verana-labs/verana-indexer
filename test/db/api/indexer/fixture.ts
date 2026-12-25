import { expect } from '@jest/globals'
import type { ApiConfig } from '../../../../src/api/config'
import { loadRoutes } from '../../../../src/api/framework/registry'
import type { ApiServer, ApiServerOptions } from '../../../../src/api/server'
import { createApiServer } from '../../../../src/api/server'
import type { Db } from '../../../../src/core/types'
import { expectRegistryShape } from '../../../helper/registry_shape'
import { type ApiFixture, openApiFixture, testConfig } from '../harness'

export interface Reply {
  status: number
  headers: Record<string, string>
  text: string
  // biome-ignore lint/suspicious/noExplicitAny: tests read the body freely
  json: any
}

export interface IndexerFixture {
  fx: ApiFixture
  api: ApiServer
  get(pathAndQuery: string, headers?: Record<string, string>): Promise<Reply>
  setState(patch: Record<string, unknown>): Promise<void>
  close(): Promise<void>
}

// The recorded segments applied, then the real indexer routes served over the same database
export async function openIndexerFixture(
  options: { proxy?: unknown; proxyFor?: ApiServerOptions['proxyFor']; config?: Partial<ApiConfig> } = {}
): Promise<IndexerFixture> {
  const fx = await openApiFixture({ routes: [] })
  const routes = await loadRoutes()
  const api = createApiServer({
    db: fx.t.db,
    routes,
    proxy: options.proxy,
    proxyFor: options.proxyFor,
    config: testConfig(options.config),
  })
  const port = await api.listen(0, '127.0.0.1')
  return {
    fx,
    api,
    async get(pathAndQuery, headers = {}) {
      const res = await fetch(`http://127.0.0.1:${port}${pathAndQuery}`, { headers })
      const text = await res.text()
      let json: unknown = null
      try {
        json = JSON.parse(text)
      } catch {
        // not JSON
      }
      return { status: res.status, headers: Object.fromEntries(res.headers.entries()), text, json }
    },
    async setState(patch) {
      await fx.t.db('indexer_state').where('id', 1).update(patch)
      api.notifyProcessed()
    },
    async close() {
      await api.close()
      await fx.close()
    },
  }
}

export const DATETIME = /^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{3}|\.[0-9]{6}|\.[0-9]{9})?Z$/

// The two segments of the recordings: 1..918 (blocks 341..918 are empty) and 919..961
export const FIRST_END = 918
export const SECOND_START = 919
export const LAST = 961

// A problem body as the registry has it, with the status and the media type of R1
export function expectProblem(reply: Reply, status: number): Reply['json'] {
  expect(reply.status).toBe(status)
  expect(reply.headers['content-type']).toBe('application/problem+json')
  expectRegistryShape('ProblemDetails', reply.json, { milestone: 'M1b', closed: true })
  expect(reply.json.type).toBe('about:blank')
  expect(reply.json.status).toBe(status)
  expect(reply.json.detail.length).toBeGreaterThan(0)
  return reply.json
}

export interface ItemRow {
  id: number
  height: number
  entity_type?: string
  entity_key?: string
  origin?: string
  time_ns?: string
  changes?: unknown
  previous?: unknown
  msg?: string | null
  msg_type_url?: string | null
  msg_type?: string | null
  tx_hash?: string | null
  routing?: Record<string, unknown>
}

// A stored item the applier did not write: the test fixes its id, height and key
export async function insertItems(db: Db, rows: ItemRow[]): Promise<void> {
  await db('activity_items').insert(
    rows.map((r) => ({
      id: String(r.id),
      height: String(r.height),
      time_ns: r.time_ns ?? '1764597200000000000',
      origin: r.origin ?? 'TX',
      tx_hash: r.tx_hash ?? null,
      msg: r.msg ?? null,
      msg_type_url: r.msg_type_url ?? null,
      msg_type: r.msg_type ?? null,
      entity_type: r.entity_type ?? 'GROUP',
      entity_key: r.entity_key ?? '1',
      changes: JSON.stringify(r.changes ?? {}),
      previous: JSON.stringify(r.previous ?? {}),
      ...r.routing,
    }))
  )
}

// Rows that tests add have ids from here on
export const SYNTHETIC_FROM = 1000

export const dropSynthetic = (db: Db): Promise<number> =>
  db('activity_items').where('id', '>=', SYNTHETIC_FROM).delete()
