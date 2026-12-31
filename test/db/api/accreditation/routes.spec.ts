import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { loadRegistry } from '../../../../src/core/registry'
import { withoutM6 } from '../../../helper/m5a1_fields'
import { M0_DIR } from '../../../helper/recordings'
import { expectRegistryShape, loadFieldRegistry } from '../../../helper/registry_shape'
import { type ApiFixture, openApiFixture } from '../harness'

const SHAPE = { milestone: 'M5a1', closed: true } as const

// The fields the M5b units add are served by their own suites
const M5B = new Set(
  (loadFieldRegistry().get('Accreditation') ?? []).filter((r) => r.owner === 'M5b').map((r) => r.field)
)
const withoutM5b = (body: Record<string, unknown>) =>
  Object.fromEntries(Object.entries(body).filter(([k]) => !M5B.has(k)))

let fx: ApiFixture
// biome-ignore lint/suspicious/noExplicitAny: tests read the body freely
type Any = any
let last = 0
let created: Any

beforeAll(async () => {
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(M0_DIR, f))
  fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
  last = Number((await fx.t.db('indexer_state').first('processed_height')).processed_height)
  created = await fx.t.db('activity_items').where({ entity_type: 'ACCREDITATION' }).orderBy('id').first()
}, 600000)
afterAll(async () => {
  await fx?.close()
})

const at = (height: number) => ({ 'At-Block-Height': String(height) })
const one = (id: string | number, h?: number) => fx.get(`/v5/accreditation/get/${id}`, h ? at(h) : {})
const history = (id: string | number, q = '', h?: number) =>
  fx.get(`/v5/accreditation/history/${id}${q ? `?${q}` : ''}`, h ? at(h) : {})

describe('AC-QRY-1 get', () => {
  test('answers {accreditation, block_height} with the registry fields and a participation summary', async () => {
    const r = await one(created.entity_key)
    expect(r.status).toBe(200)
    expect(Object.keys(r.json).sort()).toEqual(['accreditation', 'block_height'])
    expectRegistryShape(
      'Accreditation',
      withoutM5b(withoutM6('Accreditation', r.json.accreditation) as Record<string, unknown>),
      SHAPE
    )
    expect(r.json.accreditation.id).toBe(created.entity_key)
    expect(r.json.accreditation).not.toHaveProperty('trust')
    expect(r.json.accreditation.participation).toBeDefined()
  })

  test('the entry is not there before its creation block and the trust parameters are served', async () => {
    const height = Number(created.height)
    expect((await one(created.entity_key, height)).status).toBe(200)
    expect((await one(created.entity_key, height - 1)).status).toBe(404)
    expect((await one(100000)).status).toBe(404)
    expect((await fx.get(`/v5/accreditation/get/${created.entity_key}?trust_data=summary`)).status).toBe(200)
    for (const name of ['trust_data', 'trust_sections', 'trust_service_types']) {
      expect((await fx.get(`/v5/accreditation/get/${created.entity_key}?${name}=1`)).status).toBe(400)
    }
  })

  test('AV1 the creation path and the three arrays are always there, for_corporation_id adds the two lists', async () => {
    const plain = (await one(created.entity_key)).json.accreditation
    expect(['ROOT', 'SELF_CREATED', 'ONBOARDING']).toContain(plain.creation_path)
    for (const name of ['corporation', 'validator', 'controller']) {
      expect(Array.isArray(plain[`${name}_available_actions`])).toBe(true)
      for (const action of plain[`${name}_available_actions`]) expect(action).toMatch(/^MSG_TYPE_[A-Z_]+$/)
    }
    expect(Object.hasOwn(plain, 'available_actions')).toBe(false)
    expect(Object.hasOwn(plain, 'unavailable_actions')).toBe(false)
    const own = (await one(created.entity_key, undefined)).json.accreditation.corporation_id
    const asked = (await fx.get(`/v5/accreditation/get/${created.entity_key}?for_corporation_id=${own}`)).json
      .accreditation
    expect(Array.isArray(asked.available_actions)).toBe(true)
    expect(Array.isArray(asked.unavailable_actions)).toBe(true)
    for (const u of asked.unavailable_actions) expect(Object.keys(u).sort()).toEqual(['msg_type', 'reasons'])
    const unknown = (await fx.get(`/v5/accreditation/get/${created.entity_key}?for_corporation_id=987654321`)).json
    expect([unknown.accreditation.available_actions, unknown.accreditation.unavailable_actions]).toEqual([[], []])
    for (const bad of ['abc', '-1', '1.5', '99999999999999999999999'])
      expect((await fx.get(`/v5/accreditation/get/${created.entity_key}?for_corporation_id=${bad}`)).status).toBe(400)
  })

  test('a bad id, an unknown parameter and a height past the last block answer 400', async () => {
    for (const bad of ['0', 'abc', '-1', '1.5']) expect((await one(bad)).status).toBe(400)
    expect((await fx.get(`/v5/accreditation/get/${created.entity_key}?nope=1`)).status).toBe(400)
    expect((await one(created.entity_key, last + 1)).status).toBe(400)
  })

  test('an ended entry shows its marker and a live one shows none', async () => {
    const ended = await fx.t.db('accreditation_v').whereNull('valid_to').where('deleted', true).first()
    expect(ended).toBeDefined()
    const marked = (await one(ended.entry_id)).json.accreditation
    expect(marked.deleted).toBe(true)
    expect(marked.end_reason).toBeTruthy()
    expect(marked.deleted_height).toBe(String(ended.deleted_height))
    const live = await fx.t.db('accreditation_v').whereNull('valid_to').where('deleted', false).first()
    const a = (await one(live.entry_id)).json.accreditation
    expect(a).toMatchObject({
      deleted: false,
      deleted_at: null,
      deleted_height: null,
      end_reason: null,
      swept_height: null,
    })
  })
})

describe('AC-QRY-3 history', () => {
  test('lists the items of the entry newest first with the creation item last', async () => {
    const r = await history(created.entity_key)
    expect(r.status).toBe(200)
    expect(Object.keys(r.json).sort()).toEqual(['activity', 'block_height', 'entity_key', 'entity_type'])
    expect(r.json.entity_type).toBe('ACCREDITATION')
    expect(r.json.entity_key).toBe(created.entity_key)
    const heights = (r.json.activity as Any[]).map((x) => Number(x.height))
    expect(heights).toEqual([...heights].sort((a, b) => b - a))
    expect(r.json.activity.at(-1).changes.id).toBe(created.entity_key)
  })

  test('the height bounds the items and an entry with no item yet is 404', async () => {
    const height = Number(created.height)
    expect(
      (await history(created.entity_key, '', height)).json.activity.every((x: Any) => Number(x.height) <= height)
    ).toBe(true)
    expect((await history(created.entity_key, '', height - 1)).status).toBe(404)
    expect((await history(100000)).status).toBe(404)
  })

  test('the trust parameters are unknown and the id is paginated', async () => {
    for (const name of ['trust_data', 'trust_sections', 'for_corporation_id']) {
      const res = await history(created.entity_key, `${name}=1`)
      expect(res.status).toBe(400)
      expect(res.json.detail).toMatch(/unknown/i)
    }
    expect((await history(created.entity_key, 'limit=0')).status).toBe(400)
    const page = await history(created.entity_key, 'limit=1')
    expect(page.status).toBe(200)
    expect(page.json.activity).toHaveLength(1)
  })
})
