// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// IDX-TRQP-QRY-2 Recognition: does the corporation of the authority recognize the ecosystem the entity controls
import type { Api } from '../m1b/_harness'
import { DID, HEAD, sameInstant, T, VPR } from '../m8/_world'
import { errorsOf, type Matrix, recognition, resource, startMatrix, veranaOfRecognition } from './_kit'
import { ACTIONS, MESSAGES, recognize } from './_oracle'

jest.setTimeout(120_000)

let api: Api
let m: Matrix
beforeAll(async () => {
  ;({ api, matrix: m } = await startMatrix('trqp_recognize'))
})
afterAll(async () => {
  await api?.close()
})

const req = (over: Record<string, unknown> = {}) => ({
  authority_id: 'did:web:c2.test',
  entity_id: DID.c,
  action: 'issue',
  resource: resource(40),
  ...over,
})

const check = async (b: Record<string, any>): Promise<any> => {
  const res = await recognition(api, b)
  expect(res.status).toBe(200)
  const want = recognize(m.state, VPR, HEAD, b as any)
  expect(res.json.recognized).toBe(want.recognized)
  expect(res.json.message).toBe(want.message)
  expect(res.json.verana).toEqual(want.verana)
  expect(veranaOfRecognition(res.json.verana) ? '' : errorsOf(veranaOfRecognition)).toBe('')
  return res.json
}

describe('the rule: the corporation of the authority controls the ecosystem of the entity', () => {
  it('another entry of the controlling corporation: true, no message', async () => {
    const r = await check(req())
    expect(r.recognized).toBe(true)
    expect(r).not.toHaveProperty('message')
  })

  it('the entry that is the ecosystem identifier itself: true (same entry as authority and entity)', async () => {
    expect((await check(req({ authority_id: DID.c }))).recognized).toBe(true)
  })

  it('an entry of another corporation: false with no message', async () => {
    const r = await check(req({ authority_id: DID.a }))
    expect(r.recognized).toBe(false)
    expect(r).not.toHaveProperty('message')
  })

  it('the controller of the ecosystem 1 recognizes it', async () => {
    expect((await check(req({ authority_id: DID.ecs, entity_id: DID.ecs, resource: resource(10) }))).recognized).toBe(
      true
    )
  })

  it('a corporation that does not control the ecosystem 1 does not', async () => {
    expect((await check(req({ authority_id: DID.a, entity_id: DID.ecs, resource: resource(10) }))).recognized).toBe(
      false
    )
  })
})

describe('scope', () => {
  it('an entity that does not match the ecosystem of the schema is out of scope, with the breadcrumb filled', async () => {
    const r = await check(req({ entity_id: DID.a }))
    expect(r).toMatchObject({ recognized: false, message: MESSAGES.out_of_scope_recognition })
    expect(r.verana).toMatchObject({
      ecosystem_id: '2',
      ecosystem_vs_id: '4',
      corporation_id: '3',
      authority_vs_id: '9',
    })
  })

  it('the former identifier of the ecosystem entry is out of scope even inside its transition window', async () => {
    expect((await check(req({ entity_id: DID.b }))).message).toBe(MESSAGES.out_of_scope_recognition)
  })

  it('the controller of another ecosystem is out of scope', async () => {
    expect((await check(req({ entity_id: DID.ecs }))).message).toBe(MESSAGES.out_of_scope_recognition)
  })

  it('an authority that matches no entry: authority_not_service; out_of_scope is reported before it', async () => {
    expect((await check(req({ authority_id: 'did:web:nobody.test' }))).message).toBe(MESSAGES.authority_not_service)
    expect((await check(req({ authority_id: 'did:web:nobody.test', entity_id: DID.a }))).message).toBe(
      MESSAGES.out_of_scope_recognition
    )
  })

  it('a former identifier of an entry does not match as authority', async () => {
    expect((await check(req({ authority_id: 'did:web:old.test' }))).message).toBe(MESSAGES.authority_not_service)
  })

  it('comparison is exact and case-sensitive', async () => {
    expect((await check(req({ entity_id: DID.c.toUpperCase() }))).message).toBe(MESSAGES.out_of_scope_recognition)
    expect((await check(req({ authority_id: 'DID:WEB:C2.TEST' }))).message).toBe(MESSAGES.authority_not_service)
  })
})

describe('action', () => {
  it.each(ACTIONS)('%s gives the same answer and the same breadcrumb', async (action) => {
    const a = await check(req({ action }))
    const base = await check(req({ action: 'issue' }))
    expect(a).toMatchObject({ recognized: true, verana: base.verana })
  })

  it('an action outside the five is false with the unsupported-action message and the breadcrumb of the same request', async () => {
    const r = await check(req({ action: 'sell' }))
    expect(r).toMatchObject({ recognized: false, message: MESSAGES.unsupported_action })
    expect(r.verana).toEqual((await check(req({ action: 'issue' }))).verana)
    expect(r.verana.schema_id).toBe('40')
  })

  it('an action outside the five with a resource outside the profile has only evaluated_block set', async () => {
    const r = await check(req({ action: 'sell', resource: 'schema-3' }))
    expect(r.message).toBe(MESSAGES.unsupported_action)
    expect(Object.entries(r.verana).filter(([k, v]) => k !== 'evaluated_block' && v !== null)).toEqual([])
  })
})

describe('resource', () => {
  it.each([
    ['outside the grammar', 'schema-3', MESSAGES.unsupported_resource],
    ['another network', resource(40, 'other'), MESSAGES.resource_other_network],
    ['an unknown schema', resource(99999), MESSAGES.resource_not_found],
    ['a leading zero', resource('040'), MESSAGES.resource_not_found],
  ])('%s', async (_n, res, message) => {
    const r = await check(req({ resource: res }))
    expect(r).toMatchObject({ recognized: false, message })
    expect(r.verana.evaluated_block).toBe(String(HEAD))
  })

  it('an action error comes before a resource error', async () => {
    expect((await check(req({ action: 'x', resource: 'bad' }))).message).toBe(MESSAGES.unsupported_action)
  })
})

describe('breadcrumb', () => {
  it('reports the ecosystem, its controller and since when, the archived flags', async () => {
    const r = await check(req())
    expect(r.verana).toMatchObject({
      schema_id: '40',
      ecosystem_id: '2',
      ecosystem_vs_id: '4',
      corporation_id: '3',
      authority_vs_id: '9',
      ecosystem_active_egf_version: 3,
      ecosystem_archived: true,
      schema_archived: false,
    })
    expect(sameInstant(r.verana.controlling_since, T(12))).toBe(true)
    expect(sameInstant(r.verana.identifier_since, T(60))).toBe(true)
  })

  it('identifier_since is the start of the current vs_id period, not of the first one', async () => {
    const r = await check(req())
    expect(sameInstant(r.verana.identifier_since, r.verana.controlling_since)).toBe(false)
  })

  it('an archived ecosystem or schema does not change the answer; both flags are reported', async () => {
    const r = await check(req({ resource: resource(41) }))
    expect(r.recognized).toBe(true)
    expect(r.verana).toMatchObject({ ecosystem_archived: true, schema_archived: true })
  })

  it('identifier_since equals controlling_since for an ecosystem that never changed identifier', async () => {
    const r = await check(req({ authority_id: DID.ecs, entity_id: DID.ecs, resource: resource(10) }))
    expect(sameInstant(r.verana.identifier_since, T(5))).toBe(true)
    expect(sameInstant(r.verana.controlling_since, T(5))).toBe(true)
  })

  it('the corporation of the authority is not reported, only authority_vs_id', async () => {
    const r = await check(req())
    expect(r.verana).not.toHaveProperty('authority_corporation_id')
  })

  it('the response has the four echoes, time_evaluated and no other top-level member', async () => {
    const res = await recognition(api, req())
    expect(Object.keys(res.json).sort()).toEqual([
      'action',
      'authority_id',
      'entity_id',
      'recognized',
      'resource',
      'time_evaluated',
      'verana',
    ])
    expect(res.json).toMatchObject(req())
    expect(sameInstant(res.json.time_evaluated, T(HEAD))).toBe(true)
  })
})
