import { existsSync } from 'node:fs'
import path from 'node:path'
import { afterAll, beforeAll, describe, expect, jest, test } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import { loadRoutes } from '../../src/api/framework/registry'
import { createApiServer } from '../../src/api/server'
import { getConfigForEnv } from '../../src/knexfile'
import { syncRecording } from '../helper/api_harness'
import { compact, expectedEcosystems, modelAt, num, type Row } from '../helper/m5b_pending_oracle'
import { M5B_DIR } from '../helper/recordings'

// AC-QRY-4 identity fields and AC-QRY-5 tasks over the m5b recording
const DIR = M5B_DIR
const suite = describe

// biome-ignore lint/suspicious/noExplicitAny: tests read the body freely
type Any = any

jest.setTimeout(300000)

const name = `${(getConfigForEnv('test').connection as { database: string }).database}_m1b_m5b_u4`

suite('m5b recording: AC-QRY-4 and AC-QRY-5', () => {
  let db: Knex
  let base = ''
  let closeApi: () => Promise<void> = async () => undefined
  let last = 0
  let nodeEntries: Row[] = []

  const get = async (p: string, h?: number): Promise<{ status: number; json: Any }> => {
    const res = await fetch(`${base}${p}`, { headers: h === undefined ? {} : { 'At-Block-Height': String(h) } })
    return { status: res.status, json: await res.json() }
  }

  beforeAll(async () => {
    const dir = DIR
    await syncRecording(name, path.join(dir, 'seg1.jsonl.gz'))
    if (existsSync(path.join(dir, 'seg2.jsonl.gz'))) await syncRecording(name, path.join(dir, 'seg2.jsonl.gz'))
    const config = getConfigForEnv('test')
    db = knexFactory({
      ...config,
      connection: { ...(config.connection as object), database: name },
      pool: { min: 0, max: 6 },
    })
    last = Number((await db('indexer_state').first('processed_height')).processed_height)
    const proxy = {
      client: {
        earliestProxyHeight: async () => 1,
        get: async () => null,
        answer: async () => ({ kind: 'ok', body: { accreditations: nodeEntries } }),
      },
      node: { nodeInfo: async () => null, nodeLatestHeight: async () => null },
    }
    const api = createApiServer({
      db,
      routes: await loadRoutes(),
      proxy,
      config: (await import('../db/api/harness')).testConfig(),
    })
    base = `http://127.0.0.1:${await api.listen(0, '127.0.0.1')}`
    closeApi = () => api.close()
  }, 900000)
  afterAll(async () => {
    await closeApi()
    await db?.destroy()
  })

  async function probeHeights(): Promise<number[]> {
    const rows = (await db('accreditation_v').distinct('valid_from').orderBy('valid_from')) as Row[]
    const hs = rows.map((r) => Number(r.valid_from)).filter((h) => h <= last)
    const step = Math.max(1, Math.floor(hs.length / 25))
    return [...new Set([...hs.filter((_, i) => i % step === 0), last])]
  }

  test('AC-QRY-5 every corporation gets the ecosystems, schemas and entries of the versioned rows at every probe height', async () => {
    let withTasks = 0
    for (const h of await probeHeights()) {
      const m = await modelAt(db, h)
      for (const corp of m.corporations) {
        const r = await get(`/v5/accreditation/pending/flat?corporation_id=${corp}`, h)
        expect({ h, corp, status: r.status }).toEqual({ h, corp, status: 200 })
        expect({ h, corp, got: compact(r.json.ecosystems) }).toEqual({ h, corp, got: expectedEcosystems(m, corp) })
        for (const e of r.json.ecosystems) {
          expect(e.pending_tasks).toBe(e.schemas.reduce((n: number, s: Any) => n + s.pending_tasks, 0))
          withTasks++
        }
      }
    }
    expect(withTasks).toBeGreaterThan(0)
  })

  test('AC-QRY-5 limit pages the ecosystems one by one to the same list', async () => {
    const m = await modelAt(db, last)
    for (const corp of m.corporations) {
      const want = expectedEcosystems(m, corp)
      const got: Any[] = []
      let min = ''
      for (let i = 0; i < want.length + 2; i++) {
        const page = (
          await get(`/v5/accreditation/pending/flat?corporation_id=${corp}&limit=1${min ? `&min_id=${min}` : ''}`)
        ).json.ecosystems
        got.push(...page)
        if (page.length === 0) break
        min = String(BigInt(page[page.length - 1].id) + 1n)
      }
      expect({ corp, got: compact(got) }).toEqual({ corp, got: want })
    }
  })

  test('AC-QRY-4 the identity fields of every entry the node returns are those of Get Accreditation at the same block', async () => {
    let checked = 0
    for (const h of await probeHeights()) {
      const m = await modelAt(db, h)
      nodeEntries = [...m.entries.values()]
        .sort((a, b) => num(String(a.entry_id), String(b.entry_id)))
        .slice(0, 40)
        .map((e) => ({
          id: String(e.entry_id),
          schema_id: String(e.schema_id),
          role: String(e.role),
          vs_id: String(e.vs_id),
          validator_accreditation_id:
            e.validator_accreditation_id === null ? '0' : String(e.validator_accreditation_id),
          onboarding_state: String(e.onboarding_state),
        }))
      const r = await get('/v5/accreditation/beneficiaries?schema_id=1&verification=false&issuer_accreditation_id=1', h)
      expect(r.status).toBe(200)
      expect(r.json.accreditations.map((e: Any) => e.id)).toEqual(nodeEntries.map((e) => e.id))
      for (const e of r.json.accreditations) {
        const one = await get(`/v5/accreditation/get/${e.id}`, h)
        expect(one.status).toBe(200)
        for (const k of ['vid', 'corporation_id', 'ecosystem_id', 'validator_vs_id', 'validator_corporation_id'])
          expect({ h, id: e.id, k, v: e[k] }).toEqual({ h, id: e.id, k, v: one.json.accreditation[k] })
        checked++
      }
    }
    expect(checked).toBeGreaterThan(0)
  })

  test('AC-QRY-4 an entry of a later block has null identity fields before its creation and its own after', async () => {
    const created = (await db('accreditation_v')
      .select('entry_id')
      .min('valid_from as born')
      .groupBy('entry_id')
      .having(db.raw('min(valid_from) > 1'))
      .orderBy('born', 'desc')
      .first()) as Row
    expect(created).toBeDefined()
    const entry = (await db('accreditation_v')
      .where('entry_id', String(created.entry_id))
      .orderBy('valid_from')
      .first()) as Row
    nodeEntries = [
      {
        id: String(entry.entry_id),
        schema_id: String(entry.schema_id),
        role: String(entry.role),
        vs_id: String(entry.vs_id),
        onboarding_state: 'PENDING',
      },
    ]
    const born = Number(created.born)
    const q = '/v5/accreditation/beneficiaries?schema_id=1&verification=false&issuer_accreditation_id=1'
    expect((await get(`/v5/accreditation/get/${entry.entry_id}`, born - 1)).status).toBe(404)
    const before = (await get(q, born - 1)).json.accreditations[0]
    for (const k of ['vid', 'corporation_id', 'ecosystem_id', 'validator_vs_id', 'validator_corporation_id'])
      expect({ k, v: before[k] }).toEqual({ k, v: null })
    const after = (await get(q, born)).json.accreditations[0]
    expect(after.corporation_id).not.toBeNull()
    expect(after.ecosystem_id).not.toBeNull()
  })
})
