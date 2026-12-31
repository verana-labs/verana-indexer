// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Shared set-up of the RP suites: a recording in its own database, the API over it and the fake node behind it.
import '../m1b/_env'
import path from 'node:path'
import { M0_DIR, M6_DIR } from '../../helper/recordings'
import { type Api, dbName, startApi, syncRecording } from '../m1b/_harness'
import { at, expectOk, get } from '../m1b/_http'
import { CheckNode } from './_node'

export { expectProblem } from '../m1b/_http'
export { at, expectOk, get }

export interface Fx {
  db: string
  api: Api
  node: CheckNode
  files: string[]
}

export const files = (dir: string): string[] => [path.join(dir, 'seg1.jsonl.gz'), path.join(dir, 'seg2.jsonl.gz')]
export const M0_FILES = files(M0_DIR)
export const M6_FILES = files(M6_DIR)

export async function open(tag: string, list: string[] = M0_FILES): Promise<Fx> {
  const db = dbName(`rp_${tag}`)
  for (const f of list) await syncRecording(db, f)
  const node = await new CheckNode().start()
  const api = await startApi(db, { proxy: node, allChains: true })
  return { db, api, node, files: list }
}

// A new API over the same database, so the proxy cache holds no answer of an earlier test
export async function fresh(fx: Fx): Promise<void> {
  await fx.api.close()
  fx.api = await startApi(fx.db, { proxy: fx.node, allChains: true })
}

export async function close(fx: Fx | undefined): Promise<void> {
  await fx?.api.close()
  await fx?.node.stop()
}

export const getAt = (fx: Pick<Fx, 'api'>, p: string, h?: number) => get(fx.api, p, h === undefined ? {} : at(h))

// Pages of a list method until a short page, on max_id
export async function pages(
  fx: Pick<Fx, 'api'>,
  p: string,
  field: string,
  query = '',
  h?: number,
  limit = 1024
): Promise<any[]> {
  const out: any[] = []
  let maxId: string | null = null
  for (;;) {
    const q = [query, `limit=${limit}`, maxId ? `max_id=${maxId}` : ''].filter(Boolean).join('&')
    const body = expectOk(await get(fx.api, `${p}${p.includes('?') ? '&' : '?'}${q}`, h === undefined ? {} : at(h)))
    out.push(...body[field])
    if (body[field].length < limit) return out
    maxId = body[field][body[field].length - 1].id
  }
}
