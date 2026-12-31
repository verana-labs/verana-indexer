// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of live responses and recordings
// Live acceptance of the M3b methods against running services and a node
//   IDX5_LIVE_API=http://localhost:3001 IDX5_LIVE_NODE=http://<chain>:1317 IDX5_LIVE_M3B_RECORDINGS=<seg1.jsonl.gz>[,<seg2.jsonl.gz>] \
//   [IDX5_LIVE_FLIPS=<ca-flips.tsv>] [IDX5_LIVE_PARITY_FROM=<height>] jest --selectProjects replay test/replay/m3b_live.spec.ts
// The recordings are those of the live chain (kit `chain.sh record`). The node holds only the state of its current
// chain: the parity checks run for the heights of the last recording (or from IDX5_LIVE_PARITY_FROM).
import { readFileSync } from 'node:fs'
import { describe, expect, test } from '@jest/globals'
import { isM3bItem, World } from '../spec/m3b/_model'
import { loadChain } from '../spec/m3b/_recording'

const API = process.env.IDX5_LIVE_API
const NODE = process.env.IDX5_LIVE_NODE ?? ''
const PATHS = (process.env.IDX5_LIVE_M3B_RECORDINGS ?? '').split(',').filter(Boolean)
const FLIPS = process.env.IDX5_LIVE_FLIPS
const live = API && PATHS.length > 0 ? describe : describe.skip

jest.setTimeout(1_800_000)

interface Reply {
  status: number
  text: string
  json: any
}

async function call(base: string, path: string, headers: Record<string, string> = {}): Promise<Reply> {
  const res = await fetch(`${base}${path}`, { headers })
  const text = await res.text()
  let json: any
  try {
    json = JSON.parse(text)
  } catch {
    json = undefined
  }
  return { status: res.status, text, json }
}
const api = (path: string, h?: number): Promise<Reply> =>
  call(API as string, path, h === undefined ? {} : { 'At-Block-Height': String(h) })
const node = (path: string, h?: number): Promise<Reply> =>
  call(NODE, path, h === undefined ? {} : { 'x-cosmos-block-height': String(h) })

const out = (text: string) => process.stdout.write(`${text}\n`)
const zeroNull = (v: unknown): string | null => (v === undefined || v === null || String(v) === '0' ? null : String(v))

// The version fields the node serves, in the API's encoding (an absent owner is null on the API, "0" on the node)
const versionOf = (v: any): any => ({
  id: v.id,
  ecosystem_id: zeroNull(v.ecosystem_id),
  corporation_id: zeroNull(v.corporation_id),
  created: v.created,
  version: v.version,
  active_since: v.active_since ?? null,
  documents: (v.documents ?? []).map((d: any) => ({
    id: d.id,
    gfv_id: d.gfv_id,
    created: d.created,
    language: d.language,
    url: d.url,
    digest_sri: d.digest_sri,
  })),
})

const chains = PATHS.map((p) => loadChain(p))
let w: World
let nodeFrom = 0
let last = 0
let heights: number[] = []

// The heights where an M3b entity changed, the block before, the first and last of each segment and the tip
function around(): number[] {
  const set = new Set<number>([last])
  for (const h of heights) for (const d of [-1, 0, 1]) if (h + d >= nodeFrom && h + d <= last) set.add(h + d)
  for (const c of chains) {
    if (c.initialHeight >= nodeFrom) set.add(c.initialHeight)
    if (c.initialHeight - 1 >= nodeFrom) set.add(c.initialHeight - 1)
  }
  return [...set].sort((a, b) => a - b)
}

live('M3b methods against the running services', () => {
  beforeAll(async () => {
    w = new World(chains)
    last = w.lastHeight
    nodeFrom = Math.max(chains[chains.length - 1].initialHeight, Number(process.env.IDX5_LIVE_PARITY_FROM ?? 0))
    heights = [...new Set(w.items.filter(isM3bItem).map((i) => i.height))].sort((a, b) => a - b)
    out(`model over ${PATHS.length} recording(s), heights ${chains[0].initialHeight}-${last}, ${w.items.length} items`)
  }, 900_000)

  describe('parity with the node', () => {
    test('GF-QRY-5 against /gf/v1/params at the tip and at the change heights', async () => {
      let n = 0
      for (const h of around()) {
        const a = await api('/v5/governance-framework/params', h)
        const x = await node('/gf/v1/params', h)
        expect({ h, status: a.status }).toEqual({ h, status: 200 })
        expect({ h, status: x.status }).toEqual({ h, status: 200 })
        const got = a.json.params
        expect({ h, v: got }).toEqual({ h, v: x.json.params })
        expect({ h, v: a.json.council_account }).toEqual({
          h,
          v: x.json.council_account,
        })
        expect({ h, v: a.json.network_governance_framework_versions }).toEqual({
          h,
          v: x.json.network_governance_framework_versions,
        })
        expect({ h, v: a.json.ngf_acceptance_deadline ?? null }).toEqual({
          h,
          v: x.json.ngf_acceptance_deadline ?? null,
        })
        expect({ h, v: a.json.ngf_version }).toEqual({
          h,
          v: x.json.ngf_version,
        })
        n++
      }
      out(`params parity: ${n} heights, 0 differences`)
    })

    test('GF-QRY-1 against /gf/v1/get for every version id at the change heights, the block before and the tip', async () => {
      const ids = [
        ...new Set(w.items.filter((i) => i.entity_type === 'GOVERNANCE_FRAMEWORK_VERSION').map((i) => i.entity_key)),
      ]
      let n = 0
      for (const h of around()) {
        for (const id of ids) {
          const a = await api(`/v5/governance-framework/get/${id}`, h)
          const x = await node(`/gf/v1/get?id=${id}`, h)
          if (x.status === 404 || x.status === 500 || (x.status === 400 && /not found/.test(x.text))) {
            expect({ h, id, status: a.status }).toEqual({ h, id, status: 404 })
          } else {
            expect({ h, id, status: x.status }).toEqual({ h, id, status: 200 })
            expect({ h, id, status: a.status }).toEqual({ h, id, status: 200 })
            expect({ h, id, v: versionOf(a.json.version) }).toEqual({
              h,
              id,
              v: versionOf(x.json.version),
            })
          }
          n++
        }
      }
      out(`GF-QRY-1 parity: ${n} (height, version) pairs, 0 differences`)
    })

    test('GF-QRY-3 against /gf/v1/acceptance for every (ecosystem, corporation) acceptance key at the change heights', async () => {
      const keys = [
        ...new Set(w.items.filter((i) => i.entity_type === 'ECOSYSTEM_ACCEPTANCE').map((i) => i.entity_key)),
      ]
      let n = 0
      for (const h of around()) {
        for (const k of keys) {
          const [e, c] = k.split('/')
          const a = await api(`/v5/governance-framework/acceptance?ecosystem_id=${e}&corporation_id=${c}`, h)
          const x = await node(`/gf/v1/acceptance?ecosystem_id=${e}&corporation_id=${c}`, h)
          if (x.status !== 200) {
            expect({ h, k, status: a.status }).toEqual({ h, k, status: 404 })
          } else {
            expect({ h, k, status: a.status }).toEqual({ h, k, status: 200 })
            const g = a.json.acceptance
            const y = x.json.acceptance
            expect({
              h,
              k,
              v: [g.ecosystem_id, g.corporation_id, g.version, g.accepted],
            }).toEqual({
              h,
              k,
              v: [String(y.ecosystem_id), String(y.corporation_id), y.version, y.accepted],
            })
          }
          n++
        }
      }
      out(`GF-QRY-3 parity: ${n} (height, key) pairs, 0 differences`)
    })

    test('ES-QRY-1 gf fields against /ec/v1/get and CO-QRY-1 gf fields against /co/v1/get at the change heights', async () => {
      const ecos = [...new Set(w.items.filter((i) => i.entity_type === 'ECOSYSTEM').map((i) => i.entity_key))]
      const corps = [...new Set(w.items.filter((i) => i.entity_type === 'CORPORATION').map((i) => i.entity_key))]
      let n = 0
      for (const h of around()) {
        for (const id of ecos) {
          const x = await node(`/ec/v1/get?id=${id}`, h)
          const a = await api(`/v5/ecosystem/get/${id}?gf_data=ALL`, h)
          if (x.status !== 200) {
            expect({ h, id, status: a.status }).toEqual({ h, id, status: 404 })
            continue
          }
          expect({ h, id, status: a.status }).toEqual({ h, id, status: 200 })
          const g = a.json.ecosystem
          const y = x.json.ecosystem
          expect({
            h,
            id,
            v: [g.active_version, g.acceptance_deadline ?? null],
          }).toEqual({
            h,
            id,
            v: [y.active_version, y.acceptance_deadline ?? null],
          })
          expect({ h, id, v: g.versions.map(versionOf) }).toEqual({
            h,
            id,
            v: y.versions.map(versionOf),
          })
          n++
        }
        for (const id of corps) {
          const x = await node(`/co/v1/get?corporation_id=${id}`, h)
          const a = await api(`/v5/corporation/get/${id}?gf_data=ALL`, h)
          if (x.status !== 200) {
            expect({ h, id, status: a.status }).toEqual({ h, id, status: 404 })
            continue
          }
          expect({ h, id, status: a.status }).toEqual({ h, id, status: 200 })
          const g = a.json.corporation
          const y = x.json.corporation
          expect({
            h,
            id,
            v: [g.active_version, g.acceptance_deadline ?? null, g.accepted_ngf_version],
          }).toEqual({
            h,
            id,
            v: [y.active_version, y.acceptance_deadline ?? null, y.accepted_ngf_version],
          })
          expect({ h, id, v: g.versions.map(versionOf) }).toEqual({
            h,
            id,
            v: y.versions.map(versionOf),
          })
          n++
        }
      }
      out(`ES-QRY-1 and CO-QRY-1 gf field parity: ${n} (height, entity) pairs, 0 differences`)
    })
  })

  describe('Check Acceptance at the flips of the scenario logs', () => {
    const flips = FLIPS
      ? readFileSync(FLIPS, 'utf8')
          .trim()
          .split('\n')
          .slice(1)
          .map((line) => {
            const f = line.split('\t')
            return {
              kind: f[0],
              key: f[1],
              height: Number(f[2]),
              before: f[4],
              after: f[5],
            }
          })
      : []
    const py = (v: unknown): string => (typeof v === 'boolean' ? (v ? 'True' : 'False') : String(v))
    const tuple = (values: unknown[]): string => `(${values.map(py).join(', ')})`

    const withFlips = FLIPS ? test : test.skip
    withFlips('the flip table is given', () => {
      expect(flips.length).toBeGreaterThan(0)
      out(
        `flips: ${flips.length} (${flips.filter((f) => f.kind === 'ecosystem').length} ecosystem, ${flips.filter((f) => f.kind === 'network').length} network)`
      )
    })

    withFlips('every flip: the tuple after it, at its block, and before it, at the block before', async () => {
      const first = new Set(chains.map((c) => c.initialHeight))
      let n = 0
      for (const f of flips) {
        const tupleAt = async (h: number): Promise<string> => {
          if (f.kind === 'ecosystem') {
            const [e, c] = f.key.split('/')
            const r = await api(`/v5/governance-framework/check-acceptance?ecosystem_id=${e}&corporation_id=${c}`, h)
            expect({ f, h, status: r.status }).toEqual({ f, h, status: 200 })
            return tuple([r.json.accepted, r.json.in_grace, r.json.passes, r.json.version_in_force])
          }
          const r = await api(`/v5/corporation/get/${f.key.replace('corp ', '')}?gf_data=NONE`, h)
          expect({ f, h, status: r.status }).toEqual({ f, h, status: 200 })
          return tuple([r.json.corporation.ngf_pending, r.json.corporation.ngf_in_grace])
        }
        expect({ f, got: await tupleAt(f.height) }).toEqual({
          f,
          got: f.after,
        })
        n++
        if (f.before !== 'row' && !first.has(f.height)) {
          expect({ f, got: await tupleAt(f.height - 1) }).toEqual({
            f,
            got: f.before,
          })
          n++
        }
      }
      out(`flip checks: ${n} queries, 0 differences`)
    })
  })
})
