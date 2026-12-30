import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import type { ChainEvent, DecodedMsg, Handler } from '../../../../src/core/types'
import { CREDENTIAL_SCHEMA } from '../../../../src/modules/cs/entities'
import {
  archiveCredentialSchema,
  createCredentialSchema,
  updateCredentialSchema,
} from '../../../../src/modules/cs/handlers'
import { ECS_DIGESTS, jsonSchemaDigestSri } from '../../../../src/modules/cs/json_schema'
import { jsonSchemaOf } from '../../../../src/modules/cs/json_store'
import { ECOSYSTEM } from '../../../../src/modules/ec/entities'
import { VERIFIABLE_SERVICE } from '../../../../src/modules/vs/entities'
import { chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from '../../core/harness'

let t: TestDb

const SEC = BigInt(1_000_000_000)
const T0 = BigInt(1764597200) * SEC
const timeAt = (height: number): bigint => T0 + BigInt(height) * SEC + BigInt(123456789)
const iso = (ns: bigint): string => new Date(Number(ns / SEC) * 1000).toISOString().replace('.000Z', 'Z')

beforeEach(async () => {
  t = await openTestDb({}, [CREDENTIAL_SCHEMA, ECOSYSTEM, VERIFIABLE_SERVICE])
  await t.db.transaction(async (trx) => {
    await t.store.write(trx, VERIFIABLE_SERVICE, 8, 1, {
      id: 8,
      corporation_id: 4,
      vid: 'did:example:8',
      vs_account: '',
      msg_types: [],
      period: null,
      spend_limit: [],
      fee_spend_limit: [],
      created: T0,
      modified: T0,
    })
    await t.store.write(trx, ECOSYSTEM, 2, 1, {
      id: 2,
      vs_id: 8,
      created: T0,
      archived: false,
      language: 'en',
      active_version: 1,
      acceptance_deadline: null,
      archived_at: null,
      creation_fee: { denom: 'uvna', amount: '0' },
      modified: T0,
    })
  })
})
afterEach(async () => {
  await t.close()
})

const SCHEMA = (id: number, title = 'T') =>
  `{"$id":"vpr:verana:chain-1:cs:${id}","$schema":"https://json-schema.org/draft/2020-12/schema","description":"D","title":"${title}","type":"object"}`

const createMsg = (over: Record<string, unknown> = {}): DecodedMsg => ({
  typeUrl: '/verana.cs.v1.MsgCreateCredentialSchema',
  value: {
    ecosystemId: '2',
    issuerGrantorAccreditationValidityPeriod: { value: 365 },
    verifierGrantorAccreditationValidityPeriod: { value: 365 },
    issuerAccreditationValidityPeriod: { value: 180 },
    verifierAccreditationValidityPeriod: {},
    issuerOnboardingMode: 1,
    verifierOnboardingMode: 4,
    holderOnboardingMode: 2,
    verifierCredentialSchemaIds: ['3', '1'],
    pricingAssetType: 3,
    pricingAsset: 'USD',
    digestAlgorithm: 'sha384',
    subjectKind: 1,
    presentationMode: 2,
    credentialFormat: 1,
    credentialAnchoring: 2,
    presentationValidityPeriod: '3600s',
    ...over,
  },
  inner: null,
})

async function run(handler: Handler, height: number, event: ChainEvent, msg: DecodedMsg | null, over = {}) {
  await t.db.transaction(async (trx) => {
    const ctx = handlerCtx(t, trx, height, timeAt(height), txBatch(msg, { events: [event], ...over }), event)
    await handler(ctx)
    await t.items.flush(trx)
  })
}

const create = (height: number, id: number, over: Record<string, string> = {}, msg = createMsg()) =>
  run(
    createCredentialSchema,
    height,
    chainEvent(
      'create_credential_schema',
      { schema_id: String(id), now: iso(timeAt(height)), json_schema: SCHEMA(id), ...over },
      { module: 'cs' }
    ),
    msg
  )

const items = () => t.db('activity_items').where('entity_type', 'CREDENTIAL_SCHEMA').orderBy('id')

describe('create_credential_schema (S3, S4, S12-S15, S24, S25)', () => {
  test('S3 the version takes json_schema from the event and the rest from the decoded message', async () => {
    await create(10, 1)
    const v = await t.store.get(t.db, CREDENTIAL_SCHEMA, 1, 10)
    expect(v?.fields).toMatchObject({
      id: BigInt(1),
      ecosystem_id: BigInt(2),
      created: T0 + BigInt(10) * SEC,
      archived: false,
      issuer_grantor_accreditation_validity_period: 365,
      verifier_grantor_accreditation_validity_period: 365,
      issuer_accreditation_validity_period: 180,
      verifier_accreditation_validity_period: 0,
      holder_accreditation_validity_period: 0,
      issuer_onboarding_mode: 'ISSUER_ONBOARDING_MODE_OPEN',
      verifier_onboarding_mode: 'VERIFIER_ONBOARDING_MODE_CREDENTIAL',
      holder_onboarding_mode: 'HOLDER_ONBOARDING_MODE_NO_ONBOARDING_PROCESS',
      verifier_credential_schema_ids: [BigInt(3), BigInt(1)],
      subject_kind: 'SUBJECT_KIND_SERVICE',
      presentation_mode: 'PRESENTATION_MODE_ON_REQUEST',
      credential_format: 'CREDENTIAL_FORMAT_W3C_JSONLD',
      credential_anchoring: 'CREDENTIAL_ANCHORING_DIGEST',
      presentation_validity_period: BigInt(3600),
      pricing_asset_type: 'FIAT',
      pricing_asset: 'USD',
      digest_algorithm: 'sha384',
      root_accreditation_ids: [],
      archived_at: null,
    })
    expect(await jsonSchemaOf(t.db, 1, 10)).toBe(SCHEMA(1))
    expect(await jsonSchemaOf(t.db, 1, 9)).toBeNull()
  })

  test('creation_fee is the fee of the event, "0" included', async () => {
    await create(10, 1, { creation_fee: '250' })
    await create(11, 2, { creation_fee: '0' })
    expect((await t.store.get(t.db, CREDENTIAL_SCHEMA, 1, 10))?.fields.creation_fee).toEqual({
      denom: 'uvna',
      amount: '250',
    })
    expect((await t.store.get(t.db, CREDENTIAL_SCHEMA, 2, 11))?.fields.creation_fee).toEqual({
      denom: 'uvna',
      amount: '0',
    })
    const [first] = await items()
    expect(first.changes.creation_fee).toEqual({ denom: 'uvna', amount: '250' })
  })

  test('S12-S15 the computed fields come from the stored string; an essential schema digest sets ecs_kind', async () => {
    await create(10, 1)
    const v = await t.store.get(t.db, CREDENTIAL_SCHEMA, 1, 10)
    expect(v?.fields).toMatchObject({
      json_schema_id: 'vpr:verana:chain-1:cs:1',
      title: 'T',
      description: 'D',
      json_schema_digest_sri: jsonSchemaDigestSri(SCHEMA(1)),
      ecs_kind: null,
    })
    expect(jsonSchemaDigestSri(SCHEMA(1))).toMatch(/^sha384-[A-Za-z0-9+/]{64}$/)
    expect(Object.values(ECS_DIGESTS)).not.toContain(jsonSchemaDigestSri(SCHEMA(1)))
  })

  test('S3 S34 an event credential_anchoring replaces the message value', async () => {
    await create(
      10,
      1,
      { credential_anchoring: 'CREDENTIAL_ANCHORING_NO_DIGEST' },
      createMsg({ credentialAnchoring: 0 })
    )
    const v = await t.store.get(t.db, CREDENTIAL_SCHEMA, 1, 10)
    expect(v?.fields.credential_anchoring).toBe('CREDENTIAL_ANCHORING_NO_DIGEST')
  })

  test('the item has previous {}, the full state with json_schema, links the ecosystem entry and its owner (S24, S25)', async () => {
    await create(10, 1)
    const [item] = await items()
    expect(item.previous).toEqual({})
    expect(item.event_module).toBe('cs')
    expect(item.changes).toMatchObject({
      id: '1',
      ecosystem_id: '2',
      archived: false,
      json_schema: SCHEMA(1),
      verifier_credential_schema_ids: ['3', '1'],
      presentation_validity_period: '3600s',
      pricing_asset_type: 'FIAT',
      root_accreditation_ids: [],
      ecs_kind: null,
      modified: '2025-12-01T13:53:30.123456789Z',
    })
    expect(item.changes).not.toHaveProperty('archived_at')
    expect(item.vs_ids.map(String)).toEqual(['8'])
    expect(item.corporation_ids.map(String)).toEqual(['4'])
  })

  test('the message of a proposal comes from the msg attribute when no decoded message is available', async () => {
    const msg = JSON.stringify({
      ecosystem_id: '2',
      issuer_onboarding_mode: 2,
      verifier_onboarding_mode: 1,
      holder_onboarding_mode: 1,
      pricing_asset_type: 2,
      pricing_asset: 'uvna',
      digest_algorithm: 'sha384',
      verifier_credential_schema_ids: [],
      subject_kind: 2,
      presentation_mode: 0,
      credential_format: 3,
      credential_anchoring: 3,
      issuer_grantor_accreditation_validity_period: { value: 7 },
      presentation_validity_period: null,
    })
    await run(
      createCredentialSchema,
      10,
      chainEvent(
        'create_credential_schema',
        { schema_id: '5', now: iso(timeAt(10)), json_schema: SCHEMA(5), msg },
        { module: 'cs' }
      ),
      null,
      { origin: 'PROPOSAL' }
    )
    const v = await t.store.get(t.db, CREDENTIAL_SCHEMA, 5, 10)
    expect(v?.fields).toMatchObject({
      issuer_onboarding_mode: 'ISSUER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS',
      subject_kind: 'SUBJECT_KIND_PERSON',
      presentation_mode: 'PRESENTATION_MODE_UNSPECIFIED',
      credential_format: 'CREDENTIAL_FORMAT_SD_JWT',
      credential_anchoring: 'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST',
      issuer_grantor_accreditation_validity_period: 7,
      presentation_validity_period: BigInt(0),
    })
  })

  test('a schema string that is not JSON stops the block', async () => {
    await expect(create(10, 9, { json_schema: '{' })).rejects.toThrow()
  })
})

const update = (height: number, id: number, attrs: Record<string, string>) =>
  run(
    updateCredentialSchema,
    height,
    chainEvent(
      'update_credential_schema',
      {
        schema_id: String(id),
        issuer_grantor_accreditation_validity_period: '365',
        verifier_grantor_accreditation_validity_period: '365',
        issuer_accreditation_validity_period: '180',
        verifier_accreditation_validity_period: '0',
        holder_accreditation_validity_period: '0',
        presentation_validity_period: '3600',
        verifier_credential_schema_ids: '3,1',
        now: iso(timeAt(height)),
        ...attrs,
      },
      { module: 'cs' }
    ),
    null
  )

describe('update_credential_schema (S5, S6, S26)', () => {
  beforeEach(() => create(10, 1))

  test('the item holds what changed plus modified, with the former values', async () => {
    await update(20, 1, { issuer_accreditation_validity_period: '30', presentation_validity_period: '60' })
    const [, item] = await items()
    expect(item.changes).toEqual({
      issuer_accreditation_validity_period: 30,
      presentation_validity_period: '60s',
      modified: '2025-12-01T13:53:40.123456789Z',
    })
    expect(item.previous).toEqual({
      issuer_accreditation_validity_period: 180,
      presentation_validity_period: '3600s',
      modified: '2025-12-01T13:53:30.123456789Z',
    })
    const v = await t.store.get(t.db, CREDENTIAL_SCHEMA, 1, 20)
    expect(v?.fields).toMatchObject({
      issuer_accreditation_validity_period: 30,
      presentation_validity_period: BigInt(60),
    })
  })

  test('an absent verifier_credential_schema_ids attribute is the empty list', async () => {
    await update(20, 1, { verifier_credential_schema_ids: '' })
    const v = await t.store.get(t.db, CREDENTIAL_SCHEMA, 1, 20)
    expect(v?.fields.verifier_credential_schema_ids).toEqual([])
    const [, item] = await items()
    expect(item.changes.verifier_credential_schema_ids).toEqual([])
    expect(item.previous.verifier_credential_schema_ids).toEqual(['3', '1'])
  })

  test('an update that changes nothing still gives an item with modified only', async () => {
    await update(20, 1, {})
    const [, item] = await items()
    expect(Object.keys(item.changes)).toEqual(['modified'])
  })

  test('S30 the stored json_schema and the computed fields stay', async () => {
    await update(20, 1, { issuer_accreditation_validity_period: '1' })
    const v = await t.store.get(t.db, CREDENTIAL_SCHEMA, 1, 20)
    expect(v?.fields).toMatchObject({ title: 'T', json_schema_id: 'vpr:verana:chain-1:cs:1' })
    expect(await jsonSchemaOf(t.db, 1, 20)).toBe(SCHEMA(1))
  })
})

const archive = (height: number, id: number, archived: boolean) =>
  run(
    archiveCredentialSchema,
    height,
    chainEvent('archive_credential_schema', { schema_id: String(id) }, { module: 'cs' }),
    { typeUrl: '/verana.cs.v1.MsgArchiveCredentialSchema', value: { id: String(id), archive: archived }, inner: null }
  )

describe('archive_credential_schema (S7, S8)', () => {
  beforeEach(() => create(10, 1))

  test('archive sets archived and archived_at with the block time, unarchive clears both', async () => {
    await archive(20, 1, true)
    await archive(30, 1, false)
    const [, a, u] = await items()
    expect(a.changes).toEqual({
      archived: true,
      archived_at: '2025-12-01T13:53:40.123456789Z',
      modified: '2025-12-01T13:53:40.123456789Z',
    })
    expect(a.previous).toEqual({ archived: false, archived_at: null, modified: '2025-12-01T13:53:30.123456789Z' })
    expect(u.changes).toEqual({ archived: false, archived_at: null, modified: '2025-12-01T13:53:50.123456789Z' })
    expect(u.previous).toMatchObject({ archived: true, archived_at: '2025-12-01T13:53:40.123456789Z' })
    expect((await t.store.get(t.db, CREDENTIAL_SCHEMA, 1, 20))?.fields).toMatchObject({
      archived: true,
      archived_at: timeAt(20),
    })
    expect((await t.store.get(t.db, CREDENTIAL_SCHEMA, 1, 30))?.fields).toMatchObject({
      archived: false,
      archived_at: null,
    })
  })

  test('S19 reads at an earlier block give the earlier version', async () => {
    await archive(20, 1, true)
    expect((await t.store.get(t.db, CREDENTIAL_SCHEMA, 1, 19))?.fields.archived).toBe(false)
  })
})
