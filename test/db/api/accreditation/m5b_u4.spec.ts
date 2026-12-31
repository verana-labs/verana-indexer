import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { createApiServer } from '../../../../src/api/server'
import { loadRegistry } from '../../../../src/core/registry'
import {
  compact,
  expectedEcosystems,
  type Model,
  modelAt as modelOf,
  num,
  type Row,
  tasks,
} from '../../../helper/m5b_pending_oracle'
import { M5A1_DIR } from '../../../helper/recordings'
import { expectRegistryShape } from '../../../helper/registry_shape'
import { type ApiFixture, openApiFixture, testConfig } from '../harness'

// AC-QRY-4 (Find Beneficiaries, proxied) and AC-QRY-5 (Pending Flat) over the m5a1 recording

// biome-ignore lint/suspicious/noExplicitAny: tests read the body freely
type Any = any

let fx: ApiFixture
const modelAt = (h: number): Promise<Model> => modelOf(fx.t.db, h)
let base = ''
let closeApi: () => Promise<void> = async () => undefined
let last = 0

interface Call {
  route: string
  height: number
}
const calls: Call[] = []
type Answer =
  | { kind: 'ok'; body: unknown }
  | { kind: 'notFound' | 'invalid'; message: string }
  | { kind: 'unavailable' }
let answer: (route: string, height: number) => Answer = () => ({ kind: 'ok', body: { accreditations: [] } })

const get = async (p: string, h?: number): Promise<{ status: number; json: Any }> => {
  const res = await fetch(`${base}${p}`, { headers: h === undefined ? {} : { 'At-Block-Height': String(h) } })
  return { status: res.status, json: await res.json() }
}

beforeAll(async () => {
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(M5A1_DIR, f))
  fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
  last = Number((await fx.t.db('indexer_state').first('processed_height')).processed_height)
  const proxy = {
    client: {
      earliestProxyHeight: async () => 1,
      get: async () => null,
      answer: async (route: string, height: number) => {
        calls.push({ route, height })
        return answer(route, height)
      },
    },
    node: { nodeInfo: async () => null, nodeLatestHeight: async () => null },
  }
  const api = createApiServer({ db: fx.t.db, routes: await loadRoutes(), proxy, config: testConfig() })
  base = `http://127.0.0.1:${await api.listen(0, '127.0.0.1')}`
  closeApi = () => api.close()
}, 900000)
afterAll(async () => {
  await closeApi()
  await fx?.close()
})

// Heights at which an entry of the recording changes, thinned, and the last block
async function probeHeights(): Promise<number[]> {
  const rows = (await fx.t.db('accreditation_v').distinct('valid_from').orderBy('valid_from')) as Row[]
  const hs = rows.map((r) => Number(r.valid_from)).filter((h) => h <= last)
  const step = Math.max(1, Math.floor(hs.length / 8))
  return [...new Set([...hs.filter((_, i) => i % step === 0), last])]
}

const SHAPE = { milestone: 'M5b', closed: true } as const
const FORM = 'schema_id=3&verification=false&issuer_accreditation_id=1'
const BEN = '/v5/accreditation/beneficiaries'

const nodeEntry = (over: Row = {}): Row => ({
  id: '12',
  schema_id: '3',
  role: 'ISSUER',
  vs_id: '7',
  created: '2026-12-01T10:00:00Z',
  validation_fees: '5',
  issuance_fees: '6',
  verification_fees: '7',
  validator_accreditation_id: '0',
  onboarding_state: 'VALIDATED',
  onboarding_last_state_change: '2026-12-01T10:00:00Z',
  onboarding_fees: '0',
  onboarding_deposit: '0',
  onboarding_funding_account: 'verana1x',
  onboarding_summary_digest: 'sri:abc',
  issuance_fee_discount: '0.500000000000000000',
  verification_fee_discount: '0.000000000000000000',
  ...over,
})

describe('AC-QRY-4 Find Beneficiaries', () => {
  test('X1 forwards the node parameters unchanged at the response block', async () => {
    for (const q of [
      'schema_id=3&verification=false&issuer_accreditation_id=12',
      'schema_id=3&verification=true&issuer_vs_id=7&verifier_vs_id=9',
      'schema_id=3&verification=true&issuer_accreditation_id=12&verifier_accreditation_id=14',
    ]) {
      calls.length = 0
      const r = await get(`${BEN}?${q}`)
      expect(r.status).toBe(200)
      expect(calls).toEqual([{ route: `/ac/v1/beneficiaries?${q}`, height: last }])
      expect(r.json.block_height).toBe(String(last))
    }
    calls.length = 0
    await get(`${BEN}?${FORM}`, 5)
    expect(calls).toEqual([{ route: `/ac/v1/beneficiaries?${FORM}`, height: 5 }])
  })

  test('X2 X3 an entry comes back in the indexer encodings with the five identity fields', async () => {
    const known = (await fx.t
      .db('accreditation_v')
      .whereNull('valid_to')
      .where('deleted', false)
      .whereNotNull('validator_accreditation_id')
      .first()) as Row
    const validator = (await fx.t
      .db('accreditation_v')
      .whereNull('valid_to')
      .where('entry_id', String(known.validator_accreditation_id))
      .first()) as Row
    const service = (await fx.t
      .db('verifiable_service_v')
      .whereNull('valid_to')
      .where('entry_id', String(known.vs_id))
      .first()) as Row
    const validatorService = (await fx.t
      .db('verifiable_service_v')
      .whereNull('valid_to')
      .where('entry_id', String(validator.vs_id))
      .first()) as Row
    const schema = (await fx.t
      .db('credential_schema_v')
      .whereNull('valid_to')
      .where('entry_id', String(known.schema_id))
      .first()) as Row
    answer = () => ({
      kind: 'ok',
      body: {
        accreditations: [
          nodeEntry({
            id: String(known.entry_id),
            schema_id: String(known.schema_id),
            vs_id: String(known.vs_id),
            validator_accreditation_id: String(known.validator_accreditation_id),
            effective_from: '2026-12-02T00:00:00.5Z',
            effective_until: '0001-01-01T00:00:00Z',
            vua_reward_rate: '0.250000000000000000',
            issuance_fee_discount: '1',
          }),
        ],
      },
    })
    const r = await get(`${BEN}?${FORM}`)
    expect(r.status).toBe(200)
    expectRegistryShape('FindBeneficiariesResponse', r.json, SHAPE)
    expect(r.json.accreditations).toEqual([
      {
        id: String(known.entry_id),
        schema_id: String(known.schema_id),
        role: 'ISSUER',
        vs_id: String(known.vs_id),
        created: '2026-12-01T10:00:00Z',
        effective_from: '2026-12-02T00:00:00Z',
        effective_until: null,
        validation_fees: '5',
        issuance_fees: '6',
        verification_fees: '7',
        validator_accreditation_id: String(known.validator_accreditation_id),
        onboarding_state: 'VALIDATED',
        onboarding_exp: null,
        onboarding_last_state_change: '2026-12-01T10:00:00Z',
        onboarding_fees: '0',
        onboarding_deposit: '0',
        onboarding_funding_account: 'verana1x',
        onboarding_summary_digest: 'sri:abc',
        issuance_fee_discount: '1.000000000000000000',
        verification_fee_discount: '0.000000000000000000',
        vua_reward_rate: '0.250000000000000000',
        vid: String(service.vid),
        corporation_id: String(service.corporation_id),
        ecosystem_id: String(schema.ecosystem_id),
        validator_vs_id: String(validator.vs_id),
        validator_corporation_id: String(validatorService.corporation_id),
        resolved_names: { service_name: null, controller_name: null, controller_kind: null, trusted: null },
      },
    ])
  })

  test('X2 the order of the node is kept, the identity is read at the response block and an unknown entry has none', async () => {
    const first = (await fx.t.db('accreditation_v').orderBy('valid_from').first()) as Row
    const before = Number(first.valid_from) - 1
    answer = () => ({
      kind: 'ok',
      body: {
        accreditations: [
          nodeEntry({ id: String(first.entry_id), vs_id: String(first.vs_id), schema_id: String(first.schema_id) }),
          nodeEntry({ id: '999999', vs_id: '1', validator_accreditation_id: undefined }),
        ],
      },
    })
    const now = (await get(`${BEN}?${FORM}`)).json.accreditations
    expect(now.map((e: Any) => e.id)).toEqual([String(first.entry_id), '999999'])
    expect(now[0].vid).not.toBeNull()
    expect(now[0].validator_accreditation_id).toBeNull()
    expect(now[1].validator_accreditation_id).toBeNull()
    for (const k of ['vid', 'corporation_id', 'ecosystem_id', 'validator_vs_id', 'validator_corporation_id'])
      expect({ k, v: now[1][k] }).toEqual({ k, v: null })
    if (before >= 1) {
      const past = (await get(`${BEN}?${FORM}`, before)).json.accreditations
      expect(past[0].vid).toBeNull()
    }
  })

  test('X2 an empty answer of the node is [] and carries no trust fields', async () => {
    answer = () => ({ kind: 'ok', body: {} })
    const r = await get(`${BEN}?${FORM}`)
    expect(r.json.accreditations).toEqual([])
    expect(Object.keys(r.json).sort()).toEqual(['accreditations', 'block_height'])
  })

  test('X4 a refusal of the node is a 400, a node not found is a 404 with the message of the node', async () => {
    answer = () => ({ kind: 'invalid', message: 'verifier accreditation 14 is not active' })
    const bad = await get(`${BEN}?${FORM}`)
    expect(bad.status).toBe(400)
    expect(bad.json.detail).toContain('verifier accreditation 14 is not active')
    answer = () => ({ kind: 'notFound', message: 'credential schema 99 not found' })
    const missing = await get(`${BEN}?${FORM}`)
    expect(missing.status).toBe(404)
    expect(missing.json.detail).toContain('credential schema 99 not found')
  })

  test('X5 a node that cannot answer gives accreditations null and 200', async () => {
    answer = () => ({ kind: 'unavailable' })
    const r = await get(`${BEN}?${FORM}`, 3)
    expect(r.status).toBe(200)
    expect(r.json).toEqual({ block_height: '3', accreditations: null })
  })

  test('without a node the answer is null and 200', async () => {
    const r = await fx.get(`${BEN}?${FORM}`)
    expect(r.status).toBe(200)
    expect(r.json.accreditations).toBeNull()
  })

  test('a malformed trust parameter is 400 and the node is not asked, trust_data is served', async () => {
    calls.length = 0
    for (const q of [
      'trust_data=x',
      'trust_sections=services',
      'trust_data=summary&trust_service_types=LinkedDomains',
    ]) {
      expect((await get(`${BEN}?${FORM}&${q}`)).status).toBe(400)
    }
    expect(calls).toEqual([])
    expect((await get(`${BEN}?${FORM}&trust_data=summary`)).status).toBe(200)
  })

  test('malformed parameters and a height past the last block answer 400 without a node call', async () => {
    calls.length = 0
    for (const q of [
      'verification=false&issuer_accreditation_id=1',
      'schema_id=3&issuer_accreditation_id=1',
      'schema_id=abc&verification=false&issuer_accreditation_id=1',
      'schema_id=3&verification=1&issuer_accreditation_id=1',
      'schema_id=3&verification=false&issuer_vs_id=-1',
      `${FORM}&nonsense=1`,
    ])
      expect({ q, status: (await get(`${BEN}?${q}`)).status }).toEqual({ q, status: 400 })
    expect((await get(`${BEN}?${FORM}`, last + 1)).status).toBe(400)
    expect(calls).toEqual([])
  })
})

describe('AC-QRY-5 Pending Flat', () => {
  const PEND = '/v5/accreditation/pending/flat'

  test('X6 X7 the ecosystems, schemas and entries are those of the model at every probe height, in id order', async () => {
    let withTasks = 0
    for (const h of await probeHeights()) {
      const m = await modelAt(h)
      for (const corp of m.corporations) {
        const r = await get(`${PEND}?corporation_id=${corp}`, h)
        expect({ h, corp, status: r.status }).toEqual({ h, corp, status: 200 })
        expect(Object.keys(r.json).sort()).toEqual(['block_height', 'ecosystems'])
        expectRegistryShape('PendingFlatResponse', r.json, SHAPE)
        expect({ h, corp, got: compact(r.json.ecosystems) }).toEqual({ h, corp, got: expectedEcosystems(m, corp) })
        withTasks += r.json.ecosystems.length
        for (const e of r.json.ecosystems) {
          const eco = m.ecosystems.get(e.id)
          const vs = m.services.get(String(eco?.vs_id))
          expectRegistryShape('EcosystemPending', e, SHAPE)
          expect(Object.keys(e).sort()).toEqual(['id', 'pending_tasks', 'schemas', 'vid', 'vs_id'])
          expect({ vs_id: e.vs_id, vid: e.vid }).toEqual({ vs_id: String(eco?.vs_id), vid: String(vs?.vid) })
          expect(e.pending_tasks).toBe(e.schemas.reduce((n: number, s: Any) => n + s.pending_tasks, 0))
          for (const s of e.schemas) {
            const schema = m.schemas.get(s.id)
            expectRegistryShape('CredentialSchemaPending', s, SHAPE)
            expect(Object.keys(s).sort()).toEqual([
              'description',
              'id',
              'pending_accreditations',
              'pending_tasks',
              'title',
            ])
            expect({ title: s.title, description: s.description }).toEqual({
              title: schema?.title,
              description: schema?.description,
            })
            expect(s.pending_tasks).toBe(s.pending_accreditations.length)
            expect(s.pending_tasks).toBeGreaterThan(0)
          }
        }
      }
    }
    expect(withTasks).toBeGreaterThan(0)
  })

  test('X6 each entry is the Accreditation of Get Accreditation at the same block', async () => {
    const m = await modelAt(last)
    let checked = 0
    for (const corp of m.corporations) {
      const r = await get(`${PEND}?corporation_id=${corp}`)
      for (const e of r.json.ecosystems)
        for (const s of e.schemas)
          for (const a of s.pending_accreditations) {
            expect(a).toEqual((await get(`/v5/accreditation/get/${a.id}`)).json.accreditation)
            checked++
          }
    }
    expect(checked).toBeGreaterThan(0)
  })

  test('X6 a task is gone with its deleted validator and back with it', async () => {
    const m = await modelAt(last)
    const corp = [...m.corporations].find((c) => tasks(m, c).length > 0) as string
    const task = tasks(m, corp)[0]
    const validator = String(m.entries.get(task.id)?.validator_accreditation_id)
    const ids = async () =>
      (await get(`${PEND}?corporation_id=${corp}`)).json.ecosystems.flatMap((e: Any) =>
        e.schemas.flatMap((s: Any) => s.pending_accreditations.map((a: Any) => a.id))
      )
    expect(await ids()).toContain(task.id)
    const live = () => fx.t.db('accreditation_v').where('entry_id', validator).whereNull('valid_to')
    await live().update({ deleted: true })
    try {
      const after = await ids()
      expect(after).not.toContain(task.id)
      const rest = tasks(m, corp).filter((t) => String(m.entries.get(t.id)?.validator_accreditation_id) !== validator)
      expect(after.sort(num)).toEqual(rest.map((t) => t.id).sort(num))
    } finally {
      await live().update({ deleted: false })
    }
    expect(await ids()).toContain(task.id)
  })

  test('X6 only a live PENDING entry is a task, until the end of its window', async () => {
    const m = await modelAt(last)
    const corp = [...m.corporations].find((c) => tasks(m, c).length > 0) as string
    const task = tasks(m, corp)[0]
    const ids = async () =>
      (await get(`${PEND}?corporation_id=${corp}`)).json.ecosystems.flatMap((e: Any) =>
        e.schemas.flatMap((s: Any) => s.pending_accreditations.map((a: Any) => a.id))
      )
    const live = () => fx.t.db('accreditation_v').where('entry_id', task.id).whereNull('valid_to')
    await live().update({ effective_until: '1000000000' })
    try {
      expect(await ids()).not.toContain(task.id)
      await live().update({ effective_until: null })
      expect(await ids()).toContain(task.id)
      await live().update({ onboarding_state: 'VALIDATED' })
      expect(await ids()).not.toContain(task.id)
      await live().update({ onboarding_state: 'PENDING', deleted: true })
      expect(await ids()).not.toContain(task.id)
    } finally {
      await live().update({
        deleted: false,
        onboarding_state: 'PENDING',
        effective_until: (m.entries.get(task.id) as Row).effective_until,
      })
    }
    expect(await ids()).toContain(task.id)
  })

  test('X8 an existing corporation without tasks answers 200 and [], an unknown one 404', async () => {
    const m = await modelAt(last)
    const none = [...m.corporations].find((c) => tasks(m, c).length === 0)
    expect(none).toBeDefined()
    const r = await get(`${PEND}?corporation_id=${none}`)
    expect(r.status).toBe(200)
    expect(r.json.ecosystems).toEqual([])
    expect((await get(`${PEND}?corporation_id=987654321`)).status).toBe(404)
    const first = (await fx.t.db('corporation_v').orderBy('valid_from', 'desc').first()) as Row
    expect((await get(`${PEND}?corporation_id=${first.entry_id}`, Number(first.valid_from) - 1)).status).toBe(404)
  })

  test('F20 limit caps the ecosystems, min_id is inclusive and max_id exclusive on the ecosystem id', async () => {
    const m = await modelAt(last)
    let bounded = false
    for (const corp of m.corporations) {
      const want = expectedEcosystems(m, corp)
      const got: Any[] = []
      let min = ''
      for (let i = 0; i < 20; i++) {
        const page = (await get(`${PEND}?corporation_id=${corp}&limit=1${min ? `&min_id=${min}` : ''}`)).json.ecosystems
        expect(page.length).toBeLessThanOrEqual(1)
        got.push(...page)
        if (page.length < 1) break
        min = String(BigInt(page[page.length - 1].id) + 1n)
      }
      expect({ corp, got: compact(got) }).toEqual({ corp, got: want })
      if (want.length === 0) continue
      bounded = true
      const first = want[0].id
      const after = String(BigInt(first) + 1n)
      const ids = async (q: string) =>
        (await get(`${PEND}?corporation_id=${corp}&${q}`)).json.ecosystems.map((e: Any) => e.id)
      expect(await ids(`min_id=${first}`)).toEqual(want.map((e) => e.id))
      expect(await ids(`min_id=${after}`)).toEqual(want.filter((e) => BigInt(e.id) > BigInt(first)).map((e) => e.id))
      expect(await ids(`max_id=${first}`)).toEqual([])
      expect(await ids(`max_id=${after}`)).toEqual([first])
      expect(await ids(`min_id=${first}&max_id=${first}`)).toEqual([])
    }
    expect(bounded).toBe(true)
  })

  test('X8 malformed parameters answer 400, trust_data is served and the sections are unknown', async () => {
    const m = await modelAt(last)
    const corp = [...m.corporations][0]
    for (const q of [
      '',
      'corporation_id=abc',
      'corporation_id=-1',
      'corporation_id=1.5',
      `corporation_id=${corp}&limit=0`,
      `corporation_id=${corp}&limit=1025`,
      `corporation_id=${corp}&limit=abc`,
      `corporation_id=${corp}&min_id=abc`,
      `corporation_id=${corp}&max_id=-1`,
      `corporation_id=${corp}&for_corporation_id=abc`,
      `corporation_id=${corp}&sort=id`,
      `corporation_id=${corp}&nonsense=1`,
    ])
      expect({ q, status: (await get(`${PEND}?${q}`)).status }).toEqual({ q, status: 400 })
    expect((await get(`${PEND}?corporation_id=${corp}`, last + 1)).status).toBe(400)
    expect((await get(`${PEND}?corporation_id=${corp}&trust_data=summary`)).status).toBe(200)
    expect((await get(`${PEND}?corporation_id=${corp}&trust_data=summary&trust_sections=services`)).status).toBe(400)
  })
})
