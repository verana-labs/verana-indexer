import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../src/api/framework/registry'
import { loadRegistry } from '../../src/core/registry'
import { type ApiFixture, openApiFixture } from '../db/api/harness'
import { M2_RECORDINGS_DIR as dir } from '../helper/recordings'
import {
  corporationSelects,
  holdersAt,
  lastMatching,
  type OracleItem,
  type OracleRow,
  readVsOracle,
  type VsOracle,
  vidSelects,
} from '../helper/vs_oracle'

const SVC = '/v5/verifiable-service'

let fx: ApiFixture | undefined
let oracle: VsOracle
let vids: string[]
let items: (OracleItem & { id: string })[]

beforeAll(async () => {
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))
  oracle = await readVsOracle(files)
  fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
  const counts = new Map<string, number>()
  for (const r of oracle.rows) counts.set(r.vid, (counts.get(r.vid) ?? 0) + 1)
  const replaced = new Set(oracle.rows.filter((r) => r.replacedHeight !== null).map((r) => r.vid))
  vids = [...new Set(oracle.rows.map((r) => r.vid))].filter((v) => (counts.get(v) ?? 0) > 1 || replaced.has(v))
  const rows = await fx.t
    .db('activity_items')
    .select('id', 'height', 'vs_ids', 'corporation_ids', 'corp_all', 'corporation_id', 'event_type')
  items = rows.map((r) => ({
    id: String(r.id),
    height: Number(r.height),
    vsIds: (r.vs_ids as unknown[]).map(String),
    corporationIds: (r.corporation_ids as unknown[]).map(String),
    corporationId: r.corporation_id === null ? null : String(r.corporation_id),
    corpAll: r.corp_all === true,
    event: String(r.event_type),
  }))
}, 600000)
afterAll(async () => {
  await fx?.close()
})

const heightsOf = (vid: string): number[] => {
  const out = new Set<number>([oracle.tip])
  for (const r of oracle.rows.filter((x) => x.vid === vid)) {
    const last = lastMatching(oracle, r)
    for (const h of [
      r.acquiredHeight - 1,
      r.acquiredHeight,
      (r.replacedHeight ?? 0) - 1,
      r.replacedHeight,
      last,
      (last ?? 0) + 1,
    ])
      if (h !== null && oracle.blockTimes.has(h)) out.add(h)
  }
  return [...out].sort((a, b) => a - b)
}

describe('identifier lookups over the recordings', () => {
  test('get by vid and list with include_former follow the rotations at every edge of every window', async () => {
    const api = fx as ApiFixture
    expect(vids.length).toBeGreaterThan(0)
    for (const vid of vids) {
      for (const h of heightsOf(vid)) {
        const want = holdersAt(oracle, vid, h)
        const headers = { 'at-block-height': String(h) }
        const reply = await api.get(`${SVC}/get?vid=${encodeURIComponent(vid)}`, headers)
        const label = `${vid} at ${h}`
        if (!want.current && want.former.length === 0) {
          expect([label, reply.status]).toEqual([label, 404])
        } else {
          expect([label, reply.status]).toEqual([label, 200])
          expect([label, reply.json.verifiable_service?.id ?? null]).toEqual([
            label,
            want.current ? String(want.current.vsId) : null,
          ])
          expect([label, reply.json.former_holders.map((x: { vs_id: string }) => x.vs_id)]).toEqual([
            label,
            want.former.map((r) => String(r.vsId)),
          ])
        }
        const list = await api.get(`${SVC}/list?vid=${encodeURIComponent(vid)}&include_former=true&limit=1024`, headers)
        const expected = [
          ...new Set([...(want.current ? [want.current.vsId] : []), ...want.former.map((r) => r.vsId)]),
        ].sort((a, b) => b - a)
        expect([label, list.json.verifiable_services.map((s: { id: string }) => Number(s.id))]).toEqual([
          label,
          expected,
        ])
      }
    }
  }, 600000)

  test('entries sharing a vid over the recording: get by vid serves the lowest id of those holding it', async () => {
    const api = fx as ApiFixture
    const tip = oracle.tip
    const shared = [...new Set(oracle.rows.map((r) => r.vid))].filter(
      (vid) => new Set(oracle.rows.filter((r) => r.vid === vid).map((r) => r.vsId)).size > 1
    )
    expect(shared.length).toBeGreaterThan(0)
    for (const vid of shared) {
      const rows = oracle.rows.filter((r) => r.vid === vid)
      for (const h of [...new Set(rows.flatMap((r) => [r.acquiredHeight, tip]))].filter((x) =>
        oracle.blockTimes.has(x)
      )) {
        const holding = rows.filter((r) => r.acquiredHeight <= h && (r.replacedHeight === null || r.replacedHeight > h))
        if (holding.length === 0) continue
        const reply = await api.get(`${SVC}/get?vid=${encodeURIComponent(vid)}`, { 'at-block-height': String(h) })
        expect([vid, h, reply.json.verifiable_service?.id]).toEqual([
          vid,
          h,
          String(Math.min(...holding.map((r) => r.vsId))),
        ])
      }
    }
  }, 600000)

  test('the vids and corporation_id filters of the events select what the spec reading selects', async () => {
    const api = fx as ApiFixture
    const byId = (ids: string[]): string[] => [...ids].sort((a, b) => Number(a) - Number(b))
    const pageOf = async (query: string): Promise<string[]> => {
      const out: string[] = []
      let after: string | null = null
      for (;;) {
        const reply = await api.get(
          `/v5/indexer/events?${query}&limit=1024${after === null ? '' : `&after_id=${after}`}`
        )
        expect(reply.status).toBe(200)
        out.push(...reply.json.events.map((e: { id: string }) => String(e.id)))
        if (reply.json.events.length === 0) return byId(out)
        after = reply.json.next_after_id
      }
    }
    for (const vid of vids) {
      const want = items.filter((i) => vidSelects(oracle, i, [vid])).map((i) => i.id)
      expect([vid, await pageOf(`vids=${encodeURIComponent(vid)}`)]).toEqual([vid, byId(want)])
    }
    const corporations = [...new Set([...oracle.entries.values()].map((e) => String(e.corporationId)))].slice(0, 12)
    for (const corporation of corporations) {
      const want = items.filter((i) => corporationSelects(oracle, i, corporation)).map((i) => i.id)
      expect([corporation, await pageOf(`corporation_id=${corporation}`)]).toEqual([corporation, byId(want)])
    }
    // both filters: the events of the holder of the identifier that are also the corporation's
    const row = oracle.rows.find((r: OracleRow) => r.replacedHeight !== null) as OracleRow
    const corporation = String(oracle.entries.get(row.vsId)?.corporationId)
    const both = items
      .filter((i) => vidSelects(oracle, i, [row.vid]) && corporationSelects(oracle, i, corporation))
      .map((i) => i.id)
    expect(await pageOf(`vids=${encodeURIComponent(row.vid)}&corporation_id=${corporation}`)).toEqual(byId(both))
  }, 600000)
})
