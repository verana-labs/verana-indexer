import { afterAll, beforeAll, describe, expect, jest, test } from '@jest/globals'
import { endMarker } from '../../../src/modules/ac/end'
import { ACCREDITATION } from '../../../src/modules/ac/entities'
import { ECOSYSTEM } from '../../../src/modules/ec/entities'
import { ECOSYSTEM_ACCEPTANCE } from '../../../src/modules/gf/entities'
import {
  emptyDepositFields,
  PARTICIPATION_TRUST_DEPOSIT,
  participationKey,
} from '../../../src/modules/td/participation'
import { withoutM6 } from '../../helper/m5a1_fields'
import { expectRegistryShape } from '../../helper/registry_shape'
import type { ApiFixture } from './harness'
import { openVsFixture } from './vs/fixture'

jest.setTimeout(240000)

const BEFORE = 924
const LIVE = 930
const AFTER = 945
const at = (h: number): Record<string, string> => ({ 'at-block-height': String(h) })
const SEC = 1_000_000_000n
const FAR = 4_102_444_800n * SEC

let fx: ApiFixture

interface World {
  ecoA: { id: string; ctl: string; ctlCorp: string; schema: string; active: number }
  ecoB: { id: string; ctl: string; ctlCorp: string; schema: string }
  vsP: string
  vsQ: string
  vsR: string
  cP: string
  cQ: string
  cR: string
}
let w: World

type Row = Record<string, unknown>

const accreditation = (id: number, vs: string, schema: string, role: string, until: bigint | null = null) => ({
  id,
  schema_id: Number(schema),
  role,
  vs_id: Number(vs),
  created: 1n,
  effective_from: 1n,
  effective_until: until,
  validation_fees: '0',
  issuance_fees: '0',
  verification_fees: '0',
  validator_accreditation_id: null,
  onboarding_state: 'VALIDATED',
  onboarding_exp: null,
  onboarding_last_state_change: 1n,
  onboarding_fees: '0',
  onboarding_deposit: '0',
  onboarding_funding_account: '',
  onboarding_summary_digest: '',
  issuance_fee_discount: '0',
  verification_fee_discount: '0',
  vua_reward_rate: null,
  modified: 1n,
})

const ids = (r: { json: Record<string, { id: string }[]> }, key: string): string[] => r.json[key].map((e) => e.id)
const num = (a: string, b: string): number => Number(a) - Number(b)

beforeAll(async () => {
  fx = await openVsFixture()
  const { db, store } = fx.t
  const ecos = (await db('ecosystem_v').whereNull('valid_to').orderBy('entry_id')) as Row[]
  const schemas = (await db('credential_schema_v').whereNull('valid_to').orderBy('entry_id')) as Row[]
  const owner = new Map(
    ((await db('verifiable_service_v').whereNull('valid_to').orderBy('entry_id')) as Row[]).map((r) => [
      String(r.entry_id),
      String(r.corporation_id),
    ])
  )
  const accepted = (await db('ecosystem_acceptance_v').whereNull('valid_to')) as Row[]
  const withSchema = ecos.filter((e) => schemas.some((s) => String(s.ecosystem_id) === String(e.entry_id)))
  const a = withSchema[0]
  const b = withSchema.find((e) => owner.get(String(e.vs_id)) !== owner.get(String(a.vs_id))) as Row
  const taken = new Set([owner.get(String(a.vs_id)), owner.get(String(b.vs_id))])
  const pickVs: string[] = []
  const usedCorp = new Set<string>()
  for (const [vs, corp] of owner) {
    const free = !accepted.some(
      (x) => String(x.ecosystem_id) === String(a.entry_id) && String(x.corporation_id) === corp
    )
    if (!taken.has(corp) && !usedCorp.has(corp) && free) {
      pickVs.push(vs)
      usedCorp.add(corp)
    }
    if (pickVs.length === 3) break
  }
  const schemaOf = (e: Row): string =>
    String(schemas.find((s) => String(s.ecosystem_id) === String(e.entry_id))?.entry_id)
  w = {
    ecoA: {
      id: String(a.entry_id),
      ctl: String(a.vs_id),
      ctlCorp: owner.get(String(a.vs_id)) as string,
      schema: schemaOf(a),
      active: Number(a.active_version),
    },
    ecoB: {
      id: String(b.entry_id),
      ctl: String(b.vs_id),
      ctlCorp: owner.get(String(b.vs_id)) as string,
      schema: schemaOf(b),
    },
    vsP: pickVs[0],
    vsQ: pickVs[1],
    vsR: pickVs[2],
    cP: owner.get(pickVs[0]) as string,
    cQ: owner.get(pickVs[1]) as string,
    cR: owner.get(pickVs[2]) as string,
  }

  const sA = w.ecoA.schema
  const ptd = async (vs: string, schema: string, role: string, entryIds: number[], height: number) => {
    const ref = { vsId: Number(vs), schemaId: Number(schema), role }
    await db.transaction(async (trx) => {
      const entry = await store.newEntry(trx, PARTICIPATION_TRUST_DEPOSIT, participationKey(ref))
      await store.write(trx, PARTICIPATION_TRUST_DEPOSIT, entry, height, {
        ...emptyDepositFields(ref),
        accreditation_ids: entryIds.map(BigInt),
      })
    })
  }
  const ac = async (id: number, vs: string, schema: string, role: string, height: number) => {
    await db.transaction(async (trx) => {
      const entry = await store.newEntry(trx, ACCREDITATION, String(id))
      await store.write(trx, ACCREDITATION, entry, height, accreditation(id, vs, schema, role))
    })
  }
  await ac(1001, w.vsP, sA, 'ISSUER', 925)
  await ac(1002, w.vsQ, sA, 'VERIFIER', 925)
  await ac(1003, w.ecoA.ctl, sA, 'ECOSYSTEM', 925)
  await ptd(w.vsP, sA, 'ISSUER', [1001], 925)
  await ptd(w.vsP, sA, 'VERIFIER', [], 925)
  await ptd(w.vsP, sA, 'ISSUER_GRANTOR', [], 925)
  await ptd(w.vsQ, sA, 'VERIFIER', [1002], 925)
  await ptd(w.vsR, sA, 'HOLDER', [], 925)
  await ptd(w.vsR, w.ecoB.schema, 'HOLDER', [], 925)
  await db.transaction(async (trx) => {
    await store.write(
      trx,
      ACCREDITATION,
      1002,
      940,
      endMarker('REVOKED', { height: 940, deletedAtNs: 940n * SEC, txHash: 'AB' })
    )
    const row = (await trx('participation_trust_deposit_v')
      .where({ vs_id: w.vsQ, schema_id: sA, role: 'VERIFIER' })
      .whereNull('valid_to')
      .first()) as Row
    await store.write(trx, PARTICIPATION_TRUST_DEPOSIT, Number(row.entry_id), 940, {
      deleted: true,
      deleted_at: 940n * SEC,
      deleted_height: 940,
      end_reason: 'EMPTIED',
      deleted_tx_hash: 'AB',
    })
    const eco = await store.get(trx, ECOSYSTEM, Number(w.ecoA.id), 935)
    await store.write(trx, ECOSYSTEM, Number(w.ecoA.id), 935, { ...eco?.fields, acceptance_deadline: FAR })
    const accept = async (corp: string, version: number) => {
      const key = `${w.ecoA.id}/${corp}`
      const entry = await store.newEntry(trx, ECOSYSTEM_ACCEPTANCE, key)
      await store.write(trx, ECOSYSTEM_ACCEPTANCE, entry, 925, {
        ecosystem_id: Number(w.ecoA.id),
        corporation_id: Number(corp),
        version,
        accepted: 925n * SEC,
      })
    }
    await accept(w.cQ, w.ecoA.active)
    await accept(w.cR, w.ecoA.active - 1)
  })
}, 600000)
afterAll(async () => {
  await fx?.close()
})

const roles = async (vs: string, h: number): Promise<Row[]> =>
  (await fx.get(`/v5/verifiable-service/get/${vs}`, at(h))).json.verifiable_service.roles

describe('VS roles (X2)', () => {
  test('one item per live deposit, by schema then by role in the enum order, with the ecosystem and the entries', async () => {
    expect(await roles(w.vsP, LIVE)).toEqual([
      { schema_id: w.ecoA.schema, ecosystem_id: w.ecoA.id, role: 'ISSUER', accreditation_ids: ['1001'] },
      { schema_id: w.ecoA.schema, ecosystem_id: w.ecoA.id, role: 'VERIFIER', accreditation_ids: [] },
      { schema_id: w.ecoA.schema, ecosystem_id: w.ecoA.id, role: 'ISSUER_GRANTOR', accreditation_ids: [] },
    ])
  })

  test('an entry without deposits has an empty list, and so has any block before them', async () => {
    expect(await roles(w.ecoA.ctl, LIVE)).toEqual([])
    expect(await roles(w.vsP, BEFORE)).toEqual([])
  })

  test('an emptied deposit leaves roles from the block that ends it', async () => {
    expect(await roles(w.vsQ, LIVE)).toHaveLength(1)
    expect(await roles(w.vsQ, AFTER)).toEqual([])
  })

  test('the list carries the same items as the get, and the shape holds', async () => {
    const list = await fx.get(`/v5/verifiable-service/list?corporation_id=${w.cP}&limit=1024`, at(LIVE))
    const got = list.json.verifiable_services.find((v: Row) => v.id === w.vsP)
    expect(got.roles).toEqual(await roles(w.vsP, LIVE))
    expectRegistryShape('VerifiableService', withoutM6('VerifiableService', got), {
      milestone: 'M5a1',
      optional: ['fee_allowance'],
    })
  })
})

describe('VS list filters (X3, X4)', () => {
  const list = async (q: string, h = LIVE): Promise<string[]> =>
    ids(await fx.get(`/v5/verifiable-service/list?${q}&limit=1024&sort=id`, at(h)), 'verifiable_services')

  test('has_accreditations=true keeps the entries with a live accreditation; a revoked one stops counting', async () => {
    const live = await list('has_accreditations=true')
    expect(live.filter((id) => [w.vsP, w.vsQ, w.ecoA.ctl].includes(id)).sort(num)).toEqual(
      [w.vsP, w.vsQ, w.ecoA.ctl].sort(num)
    )
    const after = await list('has_accreditations=true', AFTER)
    expect(after).toContain(w.vsP)
    expect(after).not.toContain(w.vsQ)
    expect(await list('has_accreditations=true', BEFORE)).not.toContain(w.vsP)
  })

  test('has_accreditations=false is the complement over all entries', async () => {
    const all = await list('')
    const yes = await list('has_accreditations=true')
    const no = await list('has_accreditations=false')
    expect([...yes, ...no].sort(num)).toEqual([...all].sort(num))
    expect(no).toContain(w.vsR)
  })

  test('schema_id keeps the entries with a live participation or accreditation under it', async () => {
    expect(await list(`schema_id=${w.ecoA.schema}`)).toEqual([w.vsP, w.vsQ, w.vsR, w.ecoA.ctl].sort(num))
    expect(await list(`schema_id=${w.ecoA.schema}`, AFTER)).toEqual([w.vsP, w.vsR, w.ecoA.ctl].sort(num))
    expect(await list(`schema_id=${w.ecoA.schema}`, BEFORE)).toEqual([])
    expect(await list(`schema_id=${w.ecoB.schema}`)).toEqual([w.vsR])
  })

  test('ecosystem_id adds the entry of the ecosystem itself to the entries under its schemas', async () => {
    expect(await list(`ecosystem_id=${w.ecoB.id}`)).toEqual([w.vsR, w.ecoB.ctl].sort(num))
    expect(await list(`ecosystem_id=${w.ecoB.id}`, BEFORE)).toEqual([w.ecoB.ctl])
    expect(await list(`ecosystem_id=${w.ecoA.id}`)).toEqual([w.vsP, w.vsQ, w.vsR, w.ecoA.ctl].sort(num))
  })

  test('the filters combine with AND', async () => {
    expect(await list(`schema_id=${w.ecoA.schema}&has_accreditations=true`)).toEqual(
      [w.vsP, w.vsQ, w.ecoA.ctl].sort(num)
    )
    expect(await list(`schema_id=${w.ecoA.schema}&has_accreditations=false`)).toEqual([w.vsR])
    expect(await list(`ecosystem_id=${w.ecoB.id}&schema_id=${w.ecoA.schema}`)).toEqual([w.vsR])
  })

  test('an id nobody holds selects nothing, even above the stored range', async () => {
    for (const id of ['999999', '9223372036854775808', '18446744073709551615']) {
      for (const name of ['schema_id', 'ecosystem_id']) {
        const reply = await fx.get(`/v5/verifiable-service/list?${name}=${id}`)
        expect([name, id, reply.status, reply.json.verifiable_services]).toEqual([name, id, 200, []])
      }
    }
  })

  test('malformed values are 400', async () => {
    for (const q of [
      'schema_id=0',
      'schema_id=x',
      'ecosystem_id=-1',
      'has_accreditations=maybe',
      'has_accreditations=',
    ]) {
      expect([q, (await fx.get(`/v5/verifiable-service/list?${q}`)).status]).toEqual([q, 400])
    }
  })

  test('the trust parameters are served', async () => {
    for (const q of ['trusted=true', 'q=ab', 'trust_data=summary'])
      expect([q, (await fx.get(`/v5/verifiable-service/list?${q}`)).status]).toEqual([q, 200])
    expect((await fx.get('/v5/verifiable-service/list?q=a')).status).toBe(400)
  })
})

describe('ES participant_corporations and participant_corporation_id (X6)', () => {
  const eco = async (id: string, h: number) => (await fx.get(`/v5/ecosystem/get/${id}`, at(h))).json.ecosystem

  test('the count is the corporations holding something under the schemas, the controller left out', async () => {
    const a = await eco(w.ecoA.id, LIVE)
    expect(new Set([w.cP, w.cQ, w.cR]).size).toBe(3)
    expect(a.participant_corporations).toBe(3)
    expect((await eco(w.ecoA.id, AFTER)).participant_corporations).toBe(2)
    expect((await eco(w.ecoA.id, BEFORE)).participant_corporations).toBe(0)
    expect((await eco(w.ecoB.id, LIVE)).participant_corporations).toBe(1)
    expectRegistryShape('Ecosystem', withoutM6('Ecosystem', a), { milestone: 'M5a2', optional: ['versions'] })
  })

  test('the list carries the same count', async () => {
    const list = await fx.get('/v5/ecosystem/list?limit=1024', at(LIVE))
    const rows = new Map(list.json.ecosystems.map((e: Row) => [e.id, e.participant_corporations]))
    expect(rows.get(w.ecoA.id)).toBe(3)
    expect(rows.get(w.ecoB.id)).toBe(1)
  })

  test('participant_corporation_id keeps the ecosystems the corporation holds something under', async () => {
    const q = async (c: string, h = LIVE) =>
      ids(await fx.get(`/v5/ecosystem/list?participant_corporation_id=${c}&limit=1024`, at(h)), 'ecosystems')
    expect(await q(w.cP)).toEqual([w.ecoA.id])
    expect((await q(w.cR)).sort(num)).toEqual([w.ecoA.id, w.ecoB.id].sort(num))
    expect(await q(w.cQ, AFTER)).toEqual([])
    expect(await q(w.cP, BEFORE)).toEqual([])
  })

  test('the controller matches only through what it holds, not through control', async () => {
    const q = async (c: string) =>
      ids(await fx.get(`/v5/ecosystem/list?participant_corporation_id=${c}&limit=1024`, at(LIVE)), 'ecosystems')
    expect(await q(w.ecoA.ctlCorp)).toContain(w.ecoA.id)
    expect(await q(w.ecoB.ctlCorp)).not.toContain(w.ecoB.id)
  })

  test('the schema list takes the same filter', async () => {
    const q = async (c: string) =>
      ids(await fx.get(`/v5/credential-schema/list?participant_corporation_id=${c}&limit=1024`, at(LIVE)), 'schemas')
    expect(await q(w.cP)).toEqual([w.ecoA.schema])
    expect((await q(w.cR)).sort(num)).toEqual([w.ecoA.schema, w.ecoB.schema].sort(num))
    expect(await q('999999')).toEqual([])
  })

  test('malformed values are 400 on both lists', async () => {
    for (const q of ['participant_corporation_id=0', 'participant_corporation_id=x', 'participant_corporation_id=']) {
      expect((await fx.get(`/v5/ecosystem/list?${q}`)).status).toBe(400)
      expect((await fx.get(`/v5/credential-schema/list?${q}`)).status).toBe(400)
    }
  })
})

describe('GF-QRY-4 pending for ECOSYSTEM (X5)', () => {
  const L = '/v5/governance-framework/acceptances'
  const rows = async (q: string, h = LIVE): Promise<Row[]> =>
    (await fx.get(`${L}?${q}&limit=1024`, at(h))).json.acceptances

  test('the parties other than the controller that accepted nothing or an older version, newest id first', async () => {
    const got = await rows(`kind=ECOSYSTEM&ecosystem_id=${w.ecoA.id}&pending=true`)
    expect(got.map((r) => r.id)).toEqual([w.cP, w.cR].sort((a, b) => num(b, a)))
    const p = got.find((r) => r.id === w.cP)
    expect(p).toMatchObject({
      kind: 'ECOSYSTEM',
      ecosystem_id: w.ecoA.id,
      corporation_id: w.cP,
      delegate: null,
      version: null,
      accepted: null,
      version_in_force: w.ecoA.active,
      current: false,
      in_grace: false,
      height: null,
      tx_hash: null,
      activity_id: null,
    })
    const r = got.find((x) => x.id === w.cR)
    expect(r).toMatchObject({ version: w.ecoA.active - 1, current: false, in_grace: false })
    expect(r?.accepted).toBe(new Date(925 * 1000).toISOString().replace('.000Z', 'Z'))
    for (const row of got) expectRegistryShape('Acceptance', row, { milestone: 'M5a1' })
  })

  test('a party that accepted the version in force is left out, and the controller never appears', async () => {
    const ids_ = (await rows(`kind=ECOSYSTEM&ecosystem_id=${w.ecoA.id}&pending=true`)).map((x) => x.id)
    expect(ids_).not.toContain(w.cQ)
    expect(ids_).not.toContain(w.ecoA.ctlCorp)
  })

  test('before the deadline a party that accepted an older version is in grace', async () => {
    const got = await rows(`kind=ECOSYSTEM&ecosystem_id=${w.ecoA.id}&pending=true`, AFTER)
    expect(got.map((r) => [r.id, r.in_grace])).toEqual(
      [w.cP, w.cR].sort((a, b) => num(b, a)).map((id) => [id, id === w.cR])
    )
  })

  test('a block before anyone held anything has no row', async () => {
    expect(await rows(`kind=ECOSYSTEM&ecosystem_id=${w.ecoA.id}&pending=true`, BEFORE)).toEqual([])
  })

  test('the corporation_id narrows the rows, and the pages follow the id', async () => {
    expect(
      (await rows(`kind=ECOSYSTEM&ecosystem_id=${w.ecoA.id}&pending=true&corporation_id=${w.cP}`)).map((r) => r.id)
    ).toEqual([w.cP])
    const page = await fx.get(`${L}?kind=ECOSYSTEM&ecosystem_id=${w.ecoA.id}&pending=true&limit=1`, at(LIVE))
    expect(page.json.acceptances).toHaveLength(1)
    const rest = await fx.get(
      `${L}?kind=ECOSYSTEM&ecosystem_id=${w.ecoA.id}&pending=true&max_id=${page.json.acceptances[0].id}`,
      at(LIVE)
    )
    expect(rest.json.acceptances.map((r: Row) => r.id)).toEqual([[w.cP, w.cR].sort(num)[0]])
  })

  test('pending=false is the current state', async () => {
    expect(await rows(`kind=ECOSYSTEM&ecosystem_id=${w.ecoA.id}&pending=false`)).toEqual(
      await rows(`kind=ECOSYSTEM&ecosystem_id=${w.ecoA.id}`)
    )
  })

  test('400 without ecosystem_id, with history or version, or with a malformed value', async () => {
    for (const q of [
      'kind=ECOSYSTEM&pending=true',
      `kind=ECOSYSTEM&corporation_id=${w.cP}&pending=true`,
      `kind=ECOSYSTEM&ecosystem_id=${w.ecoA.id}&pending=true&history=true`,
      `kind=ECOSYSTEM&ecosystem_id=${w.ecoA.id}&pending=true&version=1`,
      `kind=ECOSYSTEM&ecosystem_id=${w.ecoA.id}&pending=maybe`,
    ]) {
      expect([q, (await fx.get(`${L}?${q}`)).status]).toEqual([q, 400])
    }
  })

  test('an ecosystem that does not exist has no pending row', async () => {
    expect(await rows('kind=ECOSYSTEM&ecosystem_id=999999&pending=true')).toEqual([])
  })
})

describe('CS root_accreditation_ids (X1)', () => {
  test('the schemas carry the exported root lists from the restart on, in the registry shape', async () => {
    const reply = await fx.get('/v5/credential-schema/list?limit=1024', at(961))
    expect(reply.status).toBe(200)
    for (const s of reply.json.schemas) {
      expect(Array.isArray(s.root_accreditation_ids)).toBe(true)
      expectRegistryShape('CredentialSchema', withoutM6('CredentialSchema', s), { milestone: 'M5a1' })
    }
    const stored = (await fx.t.db('credential_schema_v').whereNull('valid_to')) as Row[]
    const byId = new Map(reply.json.schemas.map((s: Row) => [s.id, s.root_accreditation_ids]))
    for (const row of stored)
      expect(byId.get(String(row.entry_id))).toEqual((row.root_accreditation_ids as string[]).map(String))
    expect(['19', '20', '21', '22', '23'].map((id) => byId.get(id))).toEqual([['1'], ['2'], ['4', '5'], ['6'], ['11']])
    const restart = await fx.t
      .db('activity_items')
      .where({ entity_type: 'CREDENTIAL_SCHEMA', entity_key: '21' })
      .orderBy('id')
    expect(restart.at(-1).changes.root_accreditation_ids).toEqual(['4', '5'])
    const get = await fx.get(`/v5/credential-schema/get/${w.ecoA.schema}`)
    expect(get.json.schema.root_accreditation_ids).toEqual(byId.get(w.ecoA.schema))
  })
})
