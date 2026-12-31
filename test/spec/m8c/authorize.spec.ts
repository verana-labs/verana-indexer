// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// IDX-TRQP-QRY-1 Authorization: the rule table over a matrix of schemas, actions and condition states
import type { Api } from '../m1b/_harness'
import { DID, HEAD, sameInstant, T, VPR } from '../m8/_world'
import {
  authorization,
  body,
  errorsOf,
  type Matrix,
  PEG,
  PRESENTING,
  resource,
  startMatrix,
  veranaOfAuthorization,
} from './_kit'
import { ACTIONS, authorize, fiatOf, MESSAGES } from './_oracle'

jest.setTimeout(240_000)

let api: Api
let m: Matrix
beforeAll(async () => {
  ;({ api, matrix: m } = await startMatrix('trqp_authorize'))
})
afterAll(async () => {
  await api?.close()
})

const check = async (req: Record<string, any>): Promise<any> => {
  const res = await authorization(api, req)
  expect(res.status).toBe(200)
  expect(res.headers.get('content-type')).toMatch(/^application\/json/)
  const want = authorize(m.state, VPR, HEAD, req as any, PRESENTING)
  const got = res.json
  expect(typeof got.authorized).toBe('boolean')
  expect(got.authorized).toBe(want.authorized)
  expect(got.message).toBe(want.message)
  expect(got.verana).toEqual(want.verana)
  expect(veranaOfAuthorization(got.verana) ? '' : errorsOf(veranaOfAuthorization)).toBe('')
  return got
}

const ENTITIES = (): string[] => [...m.variants.map((v) => v.did), DID.ecs, DID.a, DID.b, DID.c, 'did:web:nobody.test']

describe('every action over every schema and condition state', () => {
  const schemaIndex = Array.from({ length: 13 }, (_, i) => i)
  it.each(
    schemaIndex.flatMap((i) => ACTIONS.map((a) => [i, a] as const))
  )('schema #%i, action %s', async (i, action) => {
    const schemaId = m.schemaIds[i]
    for (const entity of ENTITIES())
      await check({ authority_id: DID.ecs, entity_id: entity, action, resource: resource(schemaId) })
  })
})

describe('response shape', () => {
  it('echoes the four request fields exactly, carries time_evaluated, no time_requested, no context', async () => {
    const req = body({ entity_id: m.variants[0].did })
    const res = await authorization(api, req)
    expect(Object.keys(res.json).sort()).toEqual([
      'action',
      'authority_id',
      'authorized',
      'entity_id',
      'resource',
      'time_evaluated',
      'verana',
    ])
    expect(res.json).toMatchObject(req)
    expect(sameInstant(res.json.time_evaluated, T(HEAD))).toBe(true)
  })

  it('a false that follows from state has no message, a profile refusal has the descriptor text', async () => {
    const state = await authorization(
      api,
      body({ entity_id: m.variants.find((v) => v.name === 'none')?.did, action: 'grant_issue' })
    )
    expect(state.json.authorized).toBe(false)
    expect(state.json).not.toHaveProperty('message')
    const profile = await authorization(api, body({ action: 'nope' }))
    expect(profile.json.message).toBe(MESSAGES.unsupported_action)
  })

  it('the evaluated block is a decimal string of the head', async () => {
    const res = await authorization(api, body())
    expect(res.json.verana.evaluated_block).toBe(String(HEAD))
  })

  it('the response carries no block_height member', async () => {
    expect((await authorization(api, body())).json).not.toHaveProperty('block_height')
  })
})

describe('out-of-profile requests are 200 false with the message and only evaluated_block set', () => {
  const only = (v: any): void => {
    for (const [k, x] of Object.entries(v)) if (k !== 'evaluated_block') expect([k, x]).toEqual([k, null])
    expect(v.evaluated_block).toBe(String(HEAD))
  }
  it.each([
    ['a resource outside the grammar', body({ resource: 'cs:10' }), MESSAGES.unsupported_resource],
    [
      'a resource with an upper-case network',
      body({ resource: 'vpr:verana:VNA:cs:10' }),
      MESSAGES.unsupported_resource,
    ],
    [
      'a resource that is not a schema',
      body({ resource: `vpr:verana:${VPR}:ecosystem:1` }),
      MESSAGES.unsupported_resource,
    ],
    ['a trailing slash', body({ resource: `${resource(10)}/` }), MESSAGES.unsupported_resource],
    ['another network', body({ resource: resource(10, 'other-net') }), MESSAGES.resource_other_network],
    ['an unknown schema', body({ resource: resource(99999) }), MESSAGES.resource_not_found],
    ['a leading-zero schema number', body({ resource: resource('0010') }), MESSAGES.resource_not_found],
    ['a schema number above int64', body({ resource: resource('99999999999999999999') }), MESSAGES.resource_not_found],
  ])('%s', async (_n, req, message) => {
    const res = await authorization(api, req)
    expect(res.status).toBe(200)
    expect(res.json.authorized).toBe(false)
    expect(res.json.message).toBe(message)
    only(res.json.verana)
  })

  it('an unsupported action with a bad resource is false with the unsupported-action message and only evaluated_block set', async () => {
    for (const bad of ['cs:10', resource(10, 'other-net'), resource(99999)]) {
      const res = await authorization(api, body({ action: 'sell', resource: bad }))
      expect(res.json).toMatchObject({ authorized: false, message: MESSAGES.unsupported_action })
      only(res.json.verana)
    }
  })

  it('an unsupported action is reported before a bad resource (action, then grammar, then network, then existence)', async () => {
    expect((await authorization(api, body({ action: 'sell', resource: 'bad' }))).json.message).toBe(
      MESSAGES.unsupported_action
    )
    expect((await authorization(api, body({ resource: `vpr:verana:other:cs:99999` }))).json.message).toBe(
      MESSAGES.resource_other_network
    )
  })
})

describe('an action outside the five', () => {
  it.each([
    'sell',
    'ISSUE',
  ])('%s: false with the unsupported-action message and what the identifiers determine', async (action) => {
    const entity = m.variants[0]
    const res = await check({
      authority_id: DID.ecs,
      entity_id: entity.did,
      action,
      resource: resource(m.schemaIds[0]),
    })
    expect(res).toMatchObject({ authorized: false, message: MESSAGES.unsupported_action })
    expect(res.verana).toMatchObject({ schema_id: m.schemaIds[0], vs_id: entity.entryId })
    for (const field of [
      'ecosystem_id',
      'corporation_id',
      'controller',
      'corporation_barred',
      'barred_in_ecosystem',
      'gf_accepted',
    ])
      expect(res.verana[field]).not.toBeNull()
    for (const field of ['onboarding_mode', 'accreditation_id', 'participation_barred', 'tu', 'fiat_value'])
      expect(res.verana[field]).toBeNull()
  })

  it('with an entity that matches no entry only the schema and the ecosystem are set', async () => {
    const res = await check({
      authority_id: DID.ecs,
      entity_id: 'did:web:nobody.test',
      action: 'sell',
      resource: resource(m.schemaIds[0]),
    })
    expect(res.message).toBe(MESSAGES.unsupported_action)
    expect(res.verana.vs_id).toBeNull()
    expect(res.verana.schema_id).toBe(m.schemaIds[0])
  })
})

describe('authority and entity', () => {
  it('an authority that is not the current identifier of the ecosystem controlling the resource gives authority_not_ecosystem and still fills what is determinable', async () => {
    const res = await authorization(api, body({ authority_id: DID.a, entity_id: m.variants[0].did }))
    expect(res.json).toMatchObject({ authorized: false, message: MESSAGES.authority_not_ecosystem })
    expect(res.json.verana.vs_id).toBe(m.variants[0].entryId)
    expect(res.json.verana.ecosystem_id).toBe('1')
  })

  it('the former identifier of the ecosystem entry does not match, even in its transition window', async () => {
    const res = await authorization(api, body({ authority_id: DID.b, resource: resource(40), entity_id: DID.a }))
    expect(res.json.message).toBe(MESSAGES.authority_not_ecosystem)
  })

  it('an entity that matches no entry gives entity_not_service: vs, corporation, controller, entry, bars, tu are null; schema, ecosystem and mode stay', async () => {
    const res = await authorization(api, body({ entity_id: 'did:web:nobody.test' }))
    expect(res.json.message).toBe(MESSAGES.entity_not_service)
    const v = res.json.verana
    for (const k of [
      'vs_id',
      'corporation_id',
      'controller',
      'accreditation_id',
      'participation_barred',
      'corporation_barred',
      'barred_in_ecosystem',
      'gf_accepted',
      'tu',
      'fiat_value',
    ])
      expect([k, v[k]]).toEqual([k, null])
    expect(v).toMatchObject({ schema_id: '10', ecosystem_id: '1', onboarding_mode: 'ISSUER_ONBOARDING_MODE_OPEN' })
  })

  it('the authority error comes before the entity error', async () => {
    expect(
      (await authorization(api, body({ authority_id: DID.a, entity_id: 'did:web:nobody.test' }))).json.message
    ).toBe(MESSAGES.authority_not_ecosystem)
  })

  it('comparison is exact and case-sensitive', async () => {
    expect((await authorization(api, body({ entity_id: DID.c.toUpperCase() }))).json.message).toBe(
      MESSAGES.entity_not_service
    )
    expect((await authorization(api, body({ authority_id: DID.ecs.toUpperCase() }))).json.message).toBe(
      MESSAGES.authority_not_ecosystem
    )
  })

  it('a former identifier of an entry never matches the entity slot', async () => {
    expect((await authorization(api, body({ entity_id: 'did:web:old.test' }))).json.message).toBe(
      MESSAGES.entity_not_service
    )
  })

  it('a DID that is the ecosystem and an entry at once can be both authority and entity', async () => {
    const res = await authorization(api, body({ authority_id: DID.ecs, entity_id: DID.ecs, action: 'govern' }))
    expect(res.json.authorized).toBe(true)
    expect(res.json.verana).toMatchObject({ vs_id: '1', controller: true })
  })
})

describe('breadcrumb', () => {
  const variant = (name: string) => m.variants.find((v) => v.name === name) as { did: string; entryId: string }

  it('a pending entry is reported with null window fields (the latest entry of the participation)', async () => {
    const res = await authorization(api, body({ entity_id: variant('pending').did, action: 'grant_issue' }))
    expect(res.json.authorized).toBe(false)
    expect(res.json.verana).toMatchObject({
      accreditation_state: 'PENDING',
      effective_from: null,
      effective_until: null,
      excluded_above: false,
    })
    expect(res.json.verana.accreditation_id).not.toBeNull()
  })

  it('with several entries the active one without excluded_above wins, lowest id first; otherwise the latest entry, live or deleted', async () => {
    const v = variant('renewal')
    const want = authorize(m.state, VPR, HEAD, body({ entity_id: v.did, action: 'grant_issue' }) as any, PRESENTING)
    const res = await authorization(api, body({ entity_id: v.did, action: 'grant_issue' }))
    expect(res.json.verana.accreditation_id).toBe(want.verana.accreditation_id)
    expect(res.json.verana.accreditation_state).toBe('ACTIVE')
    const gone = variant('deleted')
    const d = await authorization(api, body({ entity_id: gone.did, action: 'grant_issue' }))
    expect(d.json.verana.accreditation_state).toBe('REVOKED')
    expect(d.json.authorized).toBe(false)
  })

  it('govern reports the ECOSYSTEM participation of the entity, onboarding_mode null', async () => {
    const res = await authorization(api, body({ entity_id: variant('ok').did, action: 'govern' }))
    expect(res.json.verana.onboarding_mode).toBeNull()
    expect(res.json.verana.accreditation_state).toBe('ACTIVE')
    expect(res.json.authorized).toBe(false)
    expect(res.json.verana.controller).toBe(false)
  })

  it('govern is true for the controller without any root entry', async () => {
    const res = await authorization(api, body({ entity_id: DID.ecs, action: 'govern', resource: resource(10) }))
    expect(res.json.authorized).toBe(true)
  })

  it('tu is the zero decimal with an entry and no deposit, null with no entry at all; fiat_value is tu x peg rounded down', async () => {
    const none = await authorization(api, body({ entity_id: variant('none').did, action: 'grant_issue' }))
    expect(none.json.verana.tu).toBe('0.000000000000000000')
    expect(none.json.verana.fiat_value).toBe('0.000000000000000000')
    expect(none.json.verana.accreditation_id).toBeNull()
    const r = await authorization(api, body({ entity_id: variant('renewal').did, action: 'grant_issue' }))
    expect(r.json.verana.tu).toBe('0.333333333333333333')
    expect(r.json.verana.fiat_value).toBe(fiatOf('0.333333333333333333', PEG))
    expect(r.json.verana.fiat_value).toBe('0.833333333333333332')
  })

  it('barred_in_ecosystem is reported for the controller too, which is exempt from the bar and from GF acceptance', async () => {
    const res = await authorization(api, body({ entity_id: DID.ecs, action: 'grant_issue' }))
    expect(res.json.verana).toMatchObject({ controller: true, barred_in_ecosystem: true, gf_accepted: true })
    expect(res.json.authorized).toBe(true)
  })

  it('gf_accepted is reported under the verifier modes whose rule omits it', async () => {
    const open = m.schemaIds[0]
    const res = await authorization(
      api,
      body({ entity_id: variant('gf_not_accepted').did, action: 'verify', resource: resource(open) })
    )
    expect(res.json.verana.gf_accepted).toBe(false)
    expect(res.json.authorized).toBe(true)
  })

  it('grace counts as accepted', async () => {
    const res = await authorization(api, body({ entity_id: variant('gf_grace').did }))
    expect(res.json.verana.gf_accepted).toBe(true)
  })
})

describe('VERIFIER_ONBOARDING_MODE_CREDENTIAL', () => {
  const credentialSchema = (): string => m.schemaIds[1]
  it('passes when the entity presents a trusted credential of a schema in verifier_credential_schema_ids, and reports its schema', async () => {
    const res = await authorization(
      api,
      body({ entity_id: DID.c, action: 'verify', resource: resource(credentialSchema()) })
    )
    expect(res.json.authorized).toBe(true)
    expect(res.json.verana.credential_schema_id).toBe('3')
  })

  it('fails without such a credential, and credential_schema_id stays null', async () => {
    const res = await authorization(
      api,
      body({ entity_id: DID.a, action: 'verify', resource: resource(credentialSchema()) })
    )
    expect(res.json.authorized).toBe(false)
    expect(res.json.verana.credential_schema_id).toBeNull()
  })

  it('fails when the schema list names other schemas', async () => {
    const res = await authorization(
      api,
      body({ entity_id: DID.c, action: 'verify', resource: resource(m.schemaIds[12]) })
    )
    expect(res.json.authorized).toBe(false)
    expect(res.json.verana.credential_schema_id).toBeNull()
  })

  it('credential_schema_id is null under every other mode and action', async () => {
    const res = await authorization(
      api,
      body({ entity_id: DID.c, action: 'verify', resource: resource(m.schemaIds[0]) })
    )
    expect(res.json.verana.credential_schema_id).toBeNull()
    const issue = await authorization(
      api,
      body({ entity_id: DID.c, action: 'issue', resource: resource(credentialSchema()) })
    )
    expect(issue.json.verana.credential_schema_id).toBeNull()
  })

  it('still needs the participation and the corporation not barred', async () => {
    const barred = m.variants.find((v) => v.name === 'corporation_barred')
    const res = await authorization(
      api,
      body({ entity_id: barred?.did, action: 'verify', resource: resource(credentialSchema()) })
    )
    expect(res.json.authorized).toBe(false)
  })
})
