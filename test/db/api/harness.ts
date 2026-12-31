import { Buffer } from 'node:buffer'
import { request } from 'node:http'
import path from 'node:path'
import { type ApiConfig, apiConfig } from '../../../src/api/config'
import type { Route } from '../../../src/api/framework/route'
import { type ApiServer, createApiServer } from '../../../src/api/server'
import type { Registry } from '../../../src/core/registry'
import { replayRecordings } from '../../../src/scripts/replay'
import { testRoutes } from '../../helper/api_routes'
import { loadM1Registry } from '../../helper/m1_registry'
import { openTestDb, type TestDb } from '../core/harness'

const fixtures = path.join(__dirname, '..', '..', 'fixtures', 'v5')

// Segment 1 is blocks 1..918 (a cut of the recording to 340, then 341..918 as empty blocks), segment 2 is 919..961
export const FIRST_END = 918
export const SECOND_START = 919
export const LAST = 961

// The activity items of the replay: the params of eleven modules at block 1, one item at block 37, two at block 919
export const GENESIS_ITEMS = 11
export const ITEMS = 14

export interface Reply {
  status: number
  headers: Record<string, string>
  text: string
  // biome-ignore lint/suspicious/noExplicitAny: tests read the body freely
  json: any
}

export interface ApiFixture {
  t: TestDb
  api: ApiServer
  base: string
  port: number
  get(pathAndQuery: string, headers?: Record<string, string>): Promise<Reply>
  // the raw request text over a socket, for what fetch will not send
  raw(head: string): Promise<Reply>
  setState(patch: Record<string, unknown>): Promise<void>
  close(): Promise<void>
}

export const testConfig = (over: Partial<ApiConfig> = {}): ApiConfig =>
  apiConfig({}, { requestTimeoutMs: 3000, retryAfterSeconds: 5, cors: undefined, appVersion: '5.0.0-dev.0', ...over })

// The real applier over the two recorded segments, then the API over the same database
export async function openApiFixture(
  options: {
    config?: Partial<ApiConfig>
    routes?: Route[]
    replay?: boolean
    files?: string[]
    registry?: Registry
  } = {}
): Promise<ApiFixture> {
  const registry = options.registry ?? (await loadM1Registry())
  const t = await openTestDb({}, [...registry.entities.values()].flat())
  if (options.replay !== false) {
    const results = await replayRecordings({
      db: t.db,
      registry,
      files:
        options.files ?? ['seg1-cut.jsonl.gz', 'seg1-gap.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(fixtures, f)),
    })
    if (results.some((r) => r.status !== 'done')) throw new Error('the replay did not finish')
  }
  const api = createApiServer({ db: t.db, routes: options.routes ?? testRoutes(), config: testConfig(options.config) })
  const port = await api.listen(0, '127.0.0.1')
  const base = `http://127.0.0.1:${port}`

  const parse = (status: number, headers: Record<string, string>, text: string): Reply => {
    let json: unknown = null
    try {
      json = JSON.parse(text)
    } catch {
      // not JSON
    }
    return { status, headers, text, json }
  }

  return {
    t,
    api,
    base,
    port,
    async get(pathAndQuery, headers = {}) {
      return new Promise<Reply>((resolve, reject) => {
        const req = request({ host: '127.0.0.1', port, path: pathAndQuery, headers, method: 'GET' }, (res) => {
          const chunks: Buffer[] = []
          res.on('data', (c: Buffer) => chunks.push(c))
          res.on('end', () => {
            const out: Record<string, string> = {}
            for (const [k, v] of Object.entries(res.headers)) out[k] = Array.isArray(v) ? v.join(', ') : String(v)
            resolve(parse(res.statusCode ?? 0, out, Buffer.concat(chunks).toString('utf8')))
          })
        })
        req.on('error', reject)
        req.end()
      })
    },
    async raw(head) {
      const { connect } = await import('node:net')
      return new Promise<Reply>((resolve, reject) => {
        const socket = connect(port, '127.0.0.1')
        const chunks: Buffer[] = []
        socket.on('data', (c: Buffer) => chunks.push(c))
        socket.on('error', reject)
        socket.on('close', () => {
          const all = Buffer.concat(chunks).toString('utf8')
          const [headText, ...rest] = all.split('\r\n\r\n')
          const [statusLine, ...lines] = headText.split('\r\n')
          const headers: Record<string, string> = {}
          for (const line of lines) {
            const at = line.indexOf(':')
            headers[line.slice(0, at).toLowerCase()] = line.slice(at + 1).trim()
          }
          resolve(parse(Number(statusLine.split(' ')[1]), headers, rest.join('\r\n\r\n')))
        })
        socket.write(head)
      })
    },
    async setState(patch) {
      await t.db('indexer_state').where('id', 1).update(patch)
      api.notifyProcessed()
    },
    async close() {
      await api.close()
      await t.close()
    },
  }
}
