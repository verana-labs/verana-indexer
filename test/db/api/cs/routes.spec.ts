import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { encodeTimeNs } from '../../../../src/core/encode'
import { loadRegistry } from '../../../../src/core/registry'
import { withoutM6 } from '../../../helper/m5a1_fields'
import { M0_DIR } from '../../../helper/recordings'
import { expectRegistryShape } from '../../../helper/registry_shape'
import { type ApiFixture, openApiFixture } from '../harness'

const SHAPE = { milestone: 'M5a1', closed: true } as const

let fx: ApiFixture
// biome-ignore lint/suspicious/noExplicitAny: tests read the body freely
type Any = any
let last = 0

beforeAll(async () => {
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(M0_DIR, f))
  fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
  last = Number((await fx.t.db('indexer_state').first('processed_height')).processed_height)
}, 600000)
afterAll(async () => {
  await fx?.close()
})

const at = (height: number) => ({ 'At-Block-Height': String(height) })
const ids = (rows: Any[]): string[] => rows.map((r) => r.id)
const list = (q = '', h?: number) => fx.get(`/v5/credential-schema/list${q ? `?${q}` : ''}`, h ? at(h) : {})
const one = (id: string | number, h?: number) => fx.get(`/v5/credential-schema/get/${id}`, h ? at(h) : {})
const js = (id: string | number, h?: number) => fx.get(`/v5/credential-schema/js/${id}`, h ? at(h) : {})

describe('CS-QRY-1 get', () => {
  test('answers {schema, block_height} with the registry fields up to M5a1 and none of a later milestone', async () => {
    const r = await one(1)
    expect(r.status).toBe(200)
    expect(Object.keys(r.json).sort()).toEqual(['block_height', 'schema'])
    expectRegistryShape('CredentialSchema', withoutM6('CredentialSchema', r.json.schema), SHAPE)
    expect(r.json.schema.root_accreditation_ids).toEqual([])
    expect(r.json.schema.json_schema_id).toBe(JSON.parse(r.json.schema.json_schema).$id)
    expect(r.json.schema.json_schema_digest_sri).toMatch(/^sha384-[A-Za-z0-9+/]{64}$/)
  })

  test('S8 archived_at is the archive block time; null before it', async () => {
    const item = await fx.t
      .db('activity_items')
      .where({ entity_type: 'CREDENTIAL_SCHEMA', event_type: 'archive_credential_schema' })
      .orderBy('id')
      .first()
    const id = item.entity_key
    const height = Number(item.height)
    expect((await one(id, height - 1)).json.schema).toMatchObject({ archived: false, archived_at: null })
    const after = (await one(id, height)).json.schema
    expect(after.archived).toBe(true)
    expect(after.archived_at).toBe(encodeTimeNs(BigInt(item.time_ns), 'sub'))
    expect(after.modified).toBe(after.archived_at)
  })

  test('404 before the creation block, 404 for an unknown id, 400 for a bad id, header and parameter', async () => {
    const created = await fx.t.db('activity_items').where({ entity_type: 'CREDENTIAL_SCHEMA', entity_key: '1' }).first()
    expect((await one(1, Number(created.height))).status).toBe(200)
    expect((await one(1, Number(created.height) - 1)).status).toBe(404)
    expect((await one(100000)).status).toBe(404)
    for (const bad of ['0', 'abc', '-1', '1.5']) expect((await one(bad)).status).toBe(400)
    expect((await fx.get('/v5/credential-schema/get/1?nope=1')).status).toBe(400)
    expect((await one(1, last + 1)).status).toBe(400)
  })
})

describe('CS-QRY-2 list', () => {
  test('newest first, 64 by default, every object has the shape', async () => {
    const r = await list()
    expect(r.status).toBe(200)
    expect(Object.keys(r.json).sort()).toEqual(['block_height', 'schemas'])
    expect(r.json.schemas).toHaveLength(64)
    const numbers = ids(r.json.schemas).map(Number)
    expect(numbers).toEqual([...numbers].sort((a, b) => b - a))
    for (const s of r.json.schemas.slice(0, 3))
      expectRegistryShape('CredentialSchema', withoutM6('CredentialSchema', s), SHAPE)
  })

  test('sort, min_id and max_id, limit', async () => {
    expect(ids((await list('sort=id&limit=3')).json.schemas)).toEqual(['1', '2', '3'])
    expect(ids((await list('sort=%2Bid&limit=2')).json.schemas)).toEqual(['1', '2'])
    expect(ids((await list('min_id=10&max_id=13&sort=id')).json.schemas)).toEqual(['10', '11', '12'])
    expect((await list('min_id=13&max_id=10')).json.schemas).toEqual([])
    for (const q of ['sort=created', 'limit=0', 'limit=1025', 'nope=1', 'sort=tu'])
      expect((await list(q)).status).toBe(400)
  })

  test('ecosystem_id and archived filters, each by the table', async () => {
    const all = (await list('limit=1024')).json.schemas as Any[]
    const eco = all[0].ecosystem_id
    const want = all.filter((s) => s.ecosystem_id === eco)
    expect(ids((await list(`ecosystem_id=${eco}&limit=1024`)).json.schemas)).toEqual(ids(want))
    expect((await list('ecosystem_id=999999')).json.schemas).toEqual([])
    expect(ids((await list('archived=true')).json.schemas)).toEqual(ids(all.filter((s) => s.archived)))
    expect((await list('archived=false&limit=1024')).json.schemas).toHaveLength(all.filter((s) => !s.archived).length)
    for (const q of ['archived=1', 'archived=TRUE', 'ecosystem_id=0', 'ecosystem_id=x'])
      expect((await list(q)).status).toBe(400)
  })

  test('the seven enum filters take names; a number, an unknown name and another enum are 400', async () => {
    const all = (await list('limit=1024')).json.schemas as Any[]
    for (const f of [
      'issuer_onboarding_mode',
      'verifier_onboarding_mode',
      'holder_onboarding_mode',
      'subject_kind',
      'presentation_mode',
      'credential_format',
      'credential_anchoring',
    ]) {
      for (const value of new Set(all.map((s) => s[f]))) {
        expect(ids((await list(`${f}=${value}&limit=1024`)).json.schemas)).toEqual(
          ids(all.filter((s) => s[f] === value))
        )
      }
      expect((await list(`${f}=1`)).status).toBe(400)
      expect((await list(`${f}=NOPE`)).status).toBe(400)
      expect((await list(`${f}=COIN`)).status).toBe(400)
    }
  })

  test('A29 the digest filter is exact and takes sha384- and 64 base64 characters only', async () => {
    const all = (await list('limit=1024')).json.schemas as Any[]
    const d = all[3].json_schema_digest_sri as string
    const want = all.filter((s) => s.json_schema_digest_sri === d)
    expect(ids((await list(`json_schema_digest_sri=${encodeURIComponent(d)}`)).json.schemas)).toEqual(ids(want))
    const other = `${d.slice(0, -1)}${d.endsWith('A') ? 'B' : 'A'}`
    expect((await list(`json_schema_digest_sri=${encodeURIComponent(other)}`)).json.schemas).toEqual([])
    for (const bad of [
      'AAAA',
      `sha512-${'A'.repeat(64)}`,
      `sha384-${'A'.repeat(63)}`,
      `sha384-${'!'.repeat(64)}`,
      '',
    ]) {
      expect((await list(`json_schema_digest_sri=${encodeURIComponent(bad)}`)).status).toBe(400)
    }
  })

  test('ecs_kind, verifier_credential_schema_id, modified_after', async () => {
    expect((await list('ecs_kind=SERVICE')).json.schemas).toEqual([])
    for (const bad of [
      'ecs_kind=NOPE',
      'ecs_kind=service',
      'verifier_credential_schema_id=0',
      'modified_after=2026-01-01',
    ]) {
      expect((await list(bad)).status).toBe(400)
    }
    expect((await list('verifier_credential_schema_id=5')).status).toBe(200)
    const s = (await list('limit=1')).json.schemas[0]
    expect(ids((await list(`modified_after=${encodeURIComponent(s.modified)}`)).json.schemas)).not.toContain(s.id)
    expect((await list('modified_after=2100-01-01T00:00:00Z')).json.schemas).toEqual([])
    expect((await list('modified_after=2000-01-01T00:00:00Z&limit=1')).json.schemas).toHaveLength(1)
  })

  test('parameters of later milestones are 400 "not available in this version"', async () => {
    for (const q of ['min_accreditations=1', 'max_participations_holder=1', 'min_tu=1', 'max_tu=1']) {
      const r = await list(q)
      expect(r.status).toBe(400)
      expect(r.json.detail).toMatch(/not available in this version/)
    }
  })

  test('At-Block-Height gives the list of that block', async () => {
    const created = await fx.t.db('activity_items').where({ entity_type: 'CREDENTIAL_SCHEMA', entity_key: '2' }).first()
    const h = Number(created.height)
    expect(ids((await list('limit=1024', h)).json.schemas)).toEqual(['2', '1'])
    expect((await list('limit=1024', h - 1)).json.schemas.length).toBe(1)
  })
})

describe('CS-QRY-3 js', () => {
  test('A28 the stored string byte for byte, Content-Type exactly application/schema+json, no envelope', async () => {
    const schema = (await one(1)).json.schema
    const r = await js(1)
    expect(r.status).toBe(200)
    expect(r.headers['content-type']).toBe('application/schema+json')
    expect(r.text).toBe(schema.json_schema)
    expect(r.json.block_height).toBeUndefined()
    expect(r.json.$id).toBe(schema.json_schema_id)
  })

  test('404 before creation and for an unknown id as a problem document, 400 for a bad id or parameter', async () => {
    const created = await fx.t.db('activity_items').where({ entity_type: 'CREDENTIAL_SCHEMA', entity_key: '1' }).first()
    const before = await js(1, Number(created.height) - 1)
    expect(before.status).toBe(404)
    expect(before.headers['content-type']).toMatch(/^application\/problem\+json/)
    expect((await js(1, Number(created.height))).status).toBe(200)
    expect((await js(100000)).status).toBe(404)
    for (const bad of ['0', 'abc', '-1']) expect((await js(bad)).status).toBe(400)
    expect((await fx.get('/v5/credential-schema/js/1?x=1')).status).toBe(400)
    expect((await js(1, last + 1)).status).toBe(400)
  })
})

describe('CS-QRY-5 history', () => {
  test('the History Model envelope, newest first; archived schema has create and archive items', async () => {
    const item = await fx.t
      .db('activity_items')
      .where({ entity_type: 'CREDENTIAL_SCHEMA', event_type: 'archive_credential_schema' })
      .orderBy('id')
      .first()
    const r = await fx.get(`/v5/credential-schema/history/${item.entity_key}`)
    expect(r.status).toBe(200)
    expect(Object.keys(r.json).sort()).toEqual(['activity', 'block_height', 'entity_key', 'entity_type'])
    expect(r.json.entity_type).toBe('CREDENTIAL_SCHEMA')
    expect(r.json.activity.map((i: Any) => i.event.type)).toEqual([
      'archive_credential_schema',
      'create_credential_schema',
    ])
    expect(r.json.activity[1].changes.json_schema).toContain('"$id"')
    expect(r.json.activity[1].previous).toEqual({})
    const asc = await fx.get(`/v5/credential-schema/history/${item.entity_key}?sort=id`)
    expect(asc.json.activity.map((i: Any) => i.id)).toEqual(r.json.activity.map((i: Any) => i.id).reverse())
  })

  test('At-Block-Height cuts the items, 404 before creation or for an unknown id, entity_types is 400', async () => {
    const created = await fx.t.db('activity_items').where({ entity_type: 'CREDENTIAL_SCHEMA', entity_key: '1' }).first()
    expect((await fx.get('/v5/credential-schema/history/1', at(Number(created.height)))).json.activity).toHaveLength(1)
    expect((await fx.get('/v5/credential-schema/history/1', at(Number(created.height) - 1))).status).toBe(404)
    expect((await fx.get('/v5/credential-schema/history/100000')).status).toBe(404)
    expect((await fx.get('/v5/credential-schema/history/1?entity_types=CREDENTIAL_SCHEMA')).status).toBe(400)
    expect((await fx.get('/v5/credential-schema/history/0')).status).toBe(400)
  })
})
