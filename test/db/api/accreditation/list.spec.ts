import path from 'node:path'
import { afterAll, beforeAll, describe, expect, jest, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { loadRegistry } from '../../../../src/core/registry'
import { flagsFromVersions } from '../../../../src/modules/ac/derived'
import { M0_DIR } from '../../../helper/recordings'
import { type ApiFixture, openApiFixture } from '../harness'

jest.setTimeout(600000)

const LIST = '/v5/accreditation/list'
const STATES = [
  'PENDING',
  'FUTURE',
  'ACTIVE',
  'BARRED',
  'REVOKED',
  'SLASHED',
  'EXPIRED',
  'WITHDRAWN',
  'GENESIS_REMOVED',
]

// biome-ignore lint/suspicious/noExplicitAny: tests read the body freely
type Any = any

let fx: ApiFixture
let last = 0
let all: Any[] = []

const at = (h: number): Record<string, string> => ({ 'At-Block-Height': String(h) })
const list = (q = '', h?: number) => fx.get(`${LIST}${q ? `?${q}` : ''}`, h ? at(h) : {})
const ids = (r: Any): string[] => r.json.accreditations.map((a: Any) => a.id)

beforeAll(async () => {
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(M0_DIR, f))
  fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
  last = Number((await fx.t.db('indexer_state').first('processed_height')).processed_height)
  all = (await list('include_deleted=true&limit=1024')).json.accreditations
}, 900000)
afterAll(async () => {
  await fx?.close()
})

describe('F1 the stored filters', () => {
  test('the list holds live entries by default and the deleted ones with include_deleted', async () => {
    const live = await list('limit=1024')
    expect(live.status).toBe(200)
    expect(ids(live)).toEqual(all.filter((a) => !a.deleted).map((a) => a.id))
    expect(all.some((a) => a.deleted)).toBe(true)
    expect(live.json.block_height).toBe(String(last))
  })

  test('role, vs_id, schema_id, onboarding_state and validator_accreditation_id select by equality', async () => {
    const live = all.filter((a) => !a.deleted)
    const sample = live[Math.floor(live.length / 2)]
    const cases: [string, (a: Any) => boolean][] = [
      [`role=${sample.role}`, (a) => a.role === sample.role],
      [`vs_id=${sample.vs_id}`, (a) => a.vs_id === sample.vs_id],
      [`schema_id=${sample.schema_id}`, (a) => a.schema_id === sample.schema_id],
      [`onboarding_state=${sample.onboarding_state}`, (a) => a.onboarding_state === sample.onboarding_state],
      [
        `validator_accreditation_id=${sample.validator_accreditation_id ?? 1}`,
        (a) => a.validator_accreditation_id === String(sample.validator_accreditation_id ?? 1),
      ],
    ]
    for (const [q, keep] of cases)
      expect(ids(await list(`${q}&limit=1024`))).toEqual(live.filter(keep).map((a) => a.id))
  })

  test('filters combine with AND', async () => {
    const live = all.filter((a) => !a.deleted)
    const a0 = live[0]
    const r = await list(`role=${a0.role}&vs_id=${a0.vs_id}&limit=1024`)
    expect(ids(r)).toEqual(live.filter((a) => a.role === a0.role && a.vs_id === a0.vs_id).map((a) => a.id))
  })

  test('min_id and max_id bound the id, limit caps the page', async () => {
    const live = all.filter((a) => !a.deleted)
    const mid = live[Math.floor(live.length / 2)].id
    const r = await list(`min_id=${mid}&limit=3`)
    expect(ids(r)).toEqual(
      live
        .filter((a) => BigInt(a.id) >= BigInt(mid))
        .slice(0, 3)
        .map((a) => a.id)
    )
    const cut = await list(`max_id=${mid}&limit=1024`)
    expect(ids(cut)).toEqual(live.filter((a) => BigInt(a.id) < BigInt(mid)).map((a) => a.id))
  })

  test('when outside the stored range answers 200: none before the epoch, the open-ended entries after the last time', async () => {
    const open = all.filter((a) => !a.deleted && a.effective_from !== null && a.effective_until === null)
    for (const when of ['0001-01-01T00:00:00Z', '1969-12-31T23:59:59Z']) {
      const r = await list(`when=${when}&limit=1024`)
      expect(r.status).toBe(200)
      expect(ids(r)).toEqual([])
    }
    for (const when of ['2262-04-11T23:47:16.854775807Z', '2263-01-01T00:00:00Z', '9999-12-31T23:59:59Z']) {
      const r = await list(`when=${when}&limit=1024`)
      expect(r.status).toBe(200)
      expect(ids(r)).toEqual(open.map((a) => a.id))
    }
  })

  test('a malformed value, an unknown parameter and a block past the last answer 400', async () => {
    for (const q of [
      'role=nope',
      'accreditation_state=nope',
      'vs_id=abc',
      'only_valid=maybe',
      'nope=1',
      'when=yesterday',
    ])
      expect((await list(q)).status).toBe(400)
    expect((await list('', last + 1)).status).toBe(400)
  })
})

describe('F2 the held and the later parameters', () => {
  test('q, trusted and the trust parameters answer 400 not available', async () => {
    for (const n of ['q=a', 'trusted=true', 'trust_data=summary', 'trust_sections=x', 'trust_service_types=x']) {
      const r = await list(n)
      expect(r.status).toBe(400)
      expect(r.text).toContain('is not available in this version')
    }
  })

  test('A10 min_participations and max_participations do not apply to accreditations', async () => {
    for (const n of ['min_participations', 'max_participations']) {
      const r = await list(`${n}=1`)
      expect(r.status).toBe(400)
      expect(r.json.detail).toBe(`parameter ${n} does not apply to accreditations`)
    }
  })

  test('the bounds on issued and verified are served', async () => {
    for (const n of ['min_issued', 'max_issued', 'min_verified', 'max_verified'])
      expect((await list(`${n}=0&limit=1`)).status).toBe(200)
  })
})

describe('F3 the state filters at the head follow the shadow', () => {
  test('accreditation_state selects the entries of that state, a deleted state by itself', async () => {
    for (const s of STATES) {
      const r = await list(`accreditation_state=${s}&limit=1024`)
      expect(r.status).toBe(200)
      expect(ids(r)).toEqual(all.filter((a) => a.accreditation_state === s).map((a) => a.id))
    }
  })

  test('only_valid, barred and renewal_pending select by the flags', async () => {
    expect(ids(await list('only_valid=true&limit=1024'))).toEqual(
      all.filter((a) => !a.deleted && a.active).map((a) => a.id)
    )
    for (const b of [true, false])
      expect(ids(await list(`barred=${b}&limit=1024`))).toEqual(
        all.filter((a) => !a.deleted && a.barred === b).map((a) => a.id)
      )
    for (const b of [true, false])
      expect(ids(await list(`renewal_pending=${b}&limit=1024`))).toEqual(
        all.filter((a) => !a.deleted && a.renewal_pending === b).map((a) => a.id)
      )
  })

  test('include_deleted with a state selects the deleted entries that are in it', async () => {
    const r = await list('include_deleted=true&only_valid=false&limit=1024')
    expect(ids(r)).toEqual(all.map((a) => a.id))
  })
})

describe('F4 a past block reads the versioned rows', () => {
  test('the state filters at an earlier block follow the state at that block', async () => {
    const heights = [Math.floor(last / 3), Math.floor(last / 2), last - 1].filter((h) => h > 0)
    for (const h of heights) {
      const body = await list('include_deleted=true&limit=1024', h)
      expect(body.status).toBe(200)
      for (const s of ['ACTIVE', 'PENDING', 'FUTURE', 'EXPIRED']) {
        const r = await list(`accreditation_state=${s}&limit=1024`, h)
        const want = body.json.accreditations.filter((a: Any) => !a.deleted && a.accreditation_state === s)
        expect(ids(r)).toEqual(want.map((a: Any) => a.id))
      }
      const time = BigInt((await fx.t.db('blocks').where('height', String(h)).first('time_ns')).time_ns)
      const flags = await flagsFromVersions(
        fx.t.db,
        body.json.accreditations.map((a: Any) => Number(a.id)),
        { height: h, timeNs: time }
      )
      for (const a of body.json.accreditations)
        expect(a.accreditation_state).toBe(flags.get(Number(a.id))?.accreditation_state)
    }
  })

  test('a limit holds across the chunks of a past read', async () => {
    const h = Math.floor(last / 2)
    const r = await list('only_valid=true&limit=2', h)
    expect(r.status).toBe(200)
    expect(r.json.accreditations.length).toBeLessThanOrEqual(2)
  })
})

describe('F5 the applicant pair', () => {
  test('applicant_vs_id and applicant_role are given together or not at all', async () => {
    expect((await list('applicant_vs_id=1')).status).toBe(400)
    expect((await list('applicant_role=ISSUER')).status).toBe(400)
    expect((await list('applicant_role=ECOSYSTEM&applicant_vs_id=1')).status).toBe(400)
  })

  test('an unknown applicant verifiable service answers 404', async () => {
    expect((await list('applicant_vs_id=999999&applicant_role=ISSUER')).status).toBe(404)
  })

  test('an applicant identifier beyond what a counter reaches answers 404', async () => {
    for (const id of ['9007199254740993', '9223372036854775807', '9223372036854775808', '18446744073709551615'])
      expect((await list(`applicant_vs_id=${id}&applicant_role=ISSUER`)).status).toBe(404)
  })
})

describe('C20 counter bounds on accreditations', () => {
  test('min and max on a counter bound the entries by its value, upper bound exclusive', async () => {
    const target = all.find((a) => !a.deleted)
    const id = String(target.id)
    await fx.t
      .db('entity_metric_current')
      .insert({ kind: 'ACCREDITATION', id, metric: 'accreditations', value: '30' })
      .onConflict(['kind', 'id', 'metric'])
      .merge()
    await fx.t
      .db('entity_metric_changes')
      .insert({ kind: 'ACCREDITATION', id, metric: 'accreditations', height: String(last), value: '30' })
    const lo = await list('min_accreditations=30&limit=1024')
    expect(ids(lo)).toContain(id)
    expect(lo.json.accreditations.every((a: Any) => a.accreditations >= 30)).toBe(true)
    expect(ids(await list('max_accreditations=30&limit=1024'))).not.toContain(id)
    expect(ids(await list('min_accreditations=30&max_accreditations=31&limit=1024'))).toEqual([id])
    expect(ids(await list('min_accreditations=30&max_accreditations=30&limit=1024'))).toEqual([])
    expect(ids(await list('min_accreditations=31&limit=1024'))).not.toContain(id)
  })

  test('min_accreditations and the per-role pair take integers and answer 400 otherwise', async () => {
    expect((await list('min_accreditations=0&limit=1')).status).toBe(200)
    expect((await list('min_accreditations_issuer=0&max_accreditations_holder=5&limit=1')).status).toBe(200)
    for (const bad of ['abc', '-1', '1.5', '']) expect((await list(`min_accreditations=${bad}`)).status).toBe(400)
  })

  test('a bound over every value leaves the list empty and a bound of 0 keeps all', async () => {
    expect(ids(await list('min_accreditations=1000000&limit=1024'))).toEqual([])
    const live = all.filter((a) => !a.deleted).map((a) => a.id)
    expect(ids(await list('min_accreditations=0&limit=1024'))).toEqual(live)
    expect(ids(await list('max_accreditations=0&limit=1024'))).toEqual([])
  })

  test('min_tu and max_tu bound the entries by the tu of their participation', async () => {
    const r = await list('min_tu=0.000000000000000001&limit=1024')
    expect(r.status).toBe(200)
    const none = await list('max_tu=0&limit=1024')
    expect(none.status).toBe(200)
    expect(ids(none)).toEqual([])
    expect((await list('min_tu=-1')).status).toBe(400)
  })
})
