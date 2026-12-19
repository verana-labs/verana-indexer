// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
import { STATUS_CODES } from 'node:http'
import type { Api } from './_harness'

export const AT = 'At-Block-Height'

export interface Res {
  status: number
  headers: Headers
  text: string
  json: any
}

export async function get(api: Pick<Api, 'url'>, path: string, headers: Record<string, string> = {}): Promise<Res> {
  const res = await fetch(`${api.url}${path}`, { headers })
  const text = await res.text()
  let json: any
  try {
    json = JSON.parse(text)
  } catch {
    json = undefined
  }
  return { status: res.status, headers: res.headers, text, json }
}

export async function post(
  api: Pick<Api, 'url'>,
  path: string,
  body: string | object,
  headers: Record<string, string> = {}
): Promise<Res> {
  const res = await fetch(`${api.url}${path}`, {
    method: 'POST',
    body: typeof body === 'string' ? body : JSON.stringify(body),
    headers,
  })
  const text = await res.text()
  let json: any
  try {
    json = JSON.parse(text)
  } catch {
    json = undefined
  }
  return { status: res.status, headers: res.headers, text, json }
}

export const at = (height: number | string): Record<string, string> => ({ [AT]: String(height) })

// R1: RFC 9457 body with the status of the response
export function expectProblem(res: Res, status: number): void {
  expect(res.status).toBe(status)
  expect(res.headers.get('content-type') ?? '').toMatch(/^application\/problem\+json/)
  const body = res.json
  expect(body).toBeDefined()
  expect(Object.keys(body).sort()).toEqual(['detail', 'status', 'title', 'type'])
  expect(body.type).toBe('about:blank')
  expect(body.title).toBe(STATUS_CODES[status])
  expect(body.status).toBe(status)
  expect(typeof body.detail).toBe('string')
  expect(body.detail.length).toBeGreaterThan(0)
}

export function expectOk(res: Res): any {
  expect({ status: res.status, text: res.status === 200 ? '' : res.text }).toEqual({ status: 200, text: '' })
  return res.json
}

export const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms))

export async function eventually<T>(fn: () => Promise<T>, ok: (v: T) => boolean, timeoutMs = 5000): Promise<T> {
  const end = Date.now() + timeoutMs
  let last = await fn()
  while (!ok(last) && Date.now() < end) {
    await sleep(100)
    last = await fn()
  }
  return last
}

// The six params methods, with the field of the body that carries the params object
export const PARAMS_PATHS = {
  vs: '/v5/verifiable-service/params',
  cs: '/v5/credential-schema/params',
  ac: '/v5/accreditation/params',
  td: '/v5/trust-deposit/params',
  ds: '/v5/distribution/params',
  xr: '/v5/exchange-rate/params',
} as const

export const HISTORY_OK = '/v5/indexer/history?entity_type=MODULE_PARAMS&entity_key=vs'

// Every M1b query method with a request that is valid on its own
export const METHODS: { name: string; path: string; takesHeight: boolean }[] = [
  { name: 'VS-QRY-4', path: PARAMS_PATHS.vs, takesHeight: true },
  { name: 'CS-QRY-4', path: PARAMS_PATHS.cs, takesHeight: true },
  { name: 'AC-QRY-6', path: PARAMS_PATHS.ac, takesHeight: true },
  { name: 'TD-QRY-2', path: PARAMS_PATHS.td, takesHeight: true },
  { name: 'DS-QRY-1', path: PARAMS_PATHS.ds, takesHeight: true },
  { name: 'XR-QRY-6', path: PARAMS_PATHS.xr, takesHeight: true },
  { name: 'INDEXER-QRY-1', path: '/v5/indexer/block-height', takesHeight: false },
  { name: 'INDEXER-QRY-2', path: '/v5/indexer/status', takesHeight: false },
  { name: 'INDEXER-QRY-3', path: '/v5/indexer/version', takesHeight: false },
  { name: 'INDEXER-QRY-5', path: '/v5/indexer/changes', takesHeight: true },
  { name: 'INDEXER-QRY-6', path: '/v5/indexer/events', takesHeight: true },
  { name: 'INDEXER-QRY-7', path: HISTORY_OK, takesHeight: true },
]

export const withQuery = (path: string, extra: string): string => `${path}${path.includes('?') ? '&' : '?'}${extra}`

// Pages of INDEXER-QRY-6 until a page holds fewer than `limit` events
export async function allEvents(api: Pick<Api, 'url'>, query = '', headers: Record<string, string> = {}, limit = 1024) {
  const events: any[] = []
  let afterId: string | null = null
  for (;;) {
    const q = [query, `limit=${limit}`, afterId ? `after_id=${afterId}` : ''].filter(Boolean).join('&')
    const body = expectOk(await get(api, `/v5/indexer/events?${q}`, headers))
    events.push(...body.events)
    if (body.events.length < limit) return events
    afterId = body.next_after_id
  }
}

// Every block that has items, by following next_change_at from the first block
export async function walkChanges(api: Pick<Api, 'url'>, from: number, until: number) {
  const pages: { height: number; body: any }[] = []
  let height: number | null = from
  while (height !== null && height <= until) {
    const body = expectOk(await get(api, '/v5/indexer/changes?limit=1024', at(height)))
    if (body.activity.length > 0) pages.push({ height, body })
    height = body.next_change_at === null ? null : Number(body.next_change_at)
  }
  return pages
}
