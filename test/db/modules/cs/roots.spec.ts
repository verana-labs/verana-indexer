import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import type { ChainEvent, DecodedMsg, Handler } from '../../../../src/core/types'
import { CREDENTIAL_SCHEMA } from '../../../../src/modules/cs/entities'
import { createCredentialSchema } from '../../../../src/modules/cs/handlers'
import { rootsAfter, syncRootAccreditations } from '../../../../src/modules/cs/roots'
import { ECOSYSTEM } from '../../../../src/modules/ec/entities'
import { VERIFIABLE_SERVICE } from '../../../../src/modules/vs/entities'
import { chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from '../../core/harness'

let t: TestDb

const SEC = BigInt(1_000_000_000)
const T0 = BigInt(1764597200) * SEC
const timeAt = (height: number): bigint => T0 + BigInt(height) * SEC
const iso = (ns: bigint): string => new Date(Number(ns / SEC) * 1000).toISOString().replace('.000Z', 'Z')

const SCHEMA = (id: number) =>
  `{"$id":"vpr:verana:chain-1:cs:${id}","$schema":"https://json-schema.org/draft/2020-12/schema","description":"D","title":"T","type":"object"}`

const createMsg: DecodedMsg = {
  typeUrl: '/verana.cs.v1.MsgCreateCredentialSchema',
  value: {
    ecosystemId: '2',
    issuerOnboardingMode: 1,
    verifierOnboardingMode: 4,
    holderOnboardingMode: 2,
    pricingAssetType: 3,
    pricingAsset: 'USD',
    digestAlgorithm: 'sha384',
    subjectKind: 1,
    presentationMode: 2,
    credentialFormat: 1,
    credentialAnchoring: 2,
  },
  inner: null,
}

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

async function run(handler: Handler, height: number, event: ChainEvent, over = {}, msg: DecodedMsg | null = null) {
  await t.db.transaction(async (trx) => {
    const ctx = handlerCtx(t, trx, height, timeAt(height), txBatch(msg, { events: [event], ...over }), event)
    await handler(ctx)
    await t.items.flush(trx)
  })
}

const createSchema = (id: number) =>
  run(
    createCredentialSchema,
    10,
    chainEvent(
      'create_credential_schema',
      { schema_id: String(id), now: iso(timeAt(10)), json_schema: SCHEMA(id) },
      { module: 'cs' }
    ),
    {},
    createMsg
  )

const ac = (type: string, attrs: Record<string, string>) => chainEvent(type, attrs, { module: 'ac' })
const roots = async (id: number, height: number) =>
  (await t.store.get(t.db, CREDENTIAL_SCHEMA, id, height))?.fields.root_accreditation_ids
const items = () => t.db('activity_items').where('entity_type', 'CREDENTIAL_SCHEMA').orderBy('id')

describe('rootsAfter (X1)', () => {
  test('create appends in chain order and refuses a repeat', () => {
    expect(rootsAfter('create_root_accreditation', 'ECOSYSTEM', 7, ['4', '5'])).toEqual(['4', '5', '7'])
    expect(() => rootsAfter('create_root_accreditation', 'ECOSYSTEM', 4, ['4'])).toThrow(/already a root/)
  })

  test('revoke and expire of an ECOSYSTEM entry remove it, keeping the order of the rest', () => {
    for (const type of ['revoke_accreditation', 'expire_accreditation']) {
      expect(rootsAfter(type, 'ECOSYSTEM', 5, ['4', '5', '7'])).toEqual(['4', '7'])
      expect(rootsAfter(type, '5', 5, ['5'])).toEqual([])
    }
  })

  test('another role, or another event, leaves the list alone', () => {
    expect(rootsAfter('revoke_accreditation', 'ISSUER', 5, ['5'])).toBeNull()
    expect(rootsAfter('expire_accreditation', undefined, 5, ['5'])).toBeNull()
    expect(rootsAfter('validate_onboarding', 'ECOSYSTEM', 5, ['5'])).toBeNull()
  })

  test('removing an id that is not a root is an error', () => {
    expect(() => rootsAfter('revoke_accreditation', 'ECOSYSTEM', 9, ['4'])).toThrow(/not a root/)
  })
})

describe('syncRootAccreditations (X1)', () => {
  beforeEach(() => createSchema(1))

  test('a root creation appends to the schema, with an item carrying the new list and modified', async () => {
    await run(
      syncRootAccreditations,
      20,
      ac('create_root_accreditation', { accreditation_id: '4', schema_id: '1', role: 'ECOSYSTEM', vs_id: '8' })
    )
    expect(await roots(1, 19)).toEqual([])
    expect(await roots(1, 20)).toEqual([BigInt(4)])
    const [, item] = await items()
    expect(item.changes).toEqual({ root_accreditation_ids: ['4'], modified: iso(timeAt(20)) })
    expect(item.previous).toEqual({ root_accreditation_ids: [], modified: iso(timeAt(10)) })
    expect(item.event_type).toBe('create_root_accreditation')
    expect(item.event_module).toBe('ac')
  })

  test('a second root is appended; a revoke removes the first', async () => {
    const create = (id: string, h: number) =>
      run(
        syncRootAccreditations,
        h,
        ac('create_root_accreditation', { accreditation_id: id, schema_id: '1', role: 'ECOSYSTEM' })
      )
    await create('4', 20)
    await create('5', 21)
    expect(await roots(1, 21)).toEqual([BigInt(4), BigInt(5)])
    await run(
      syncRootAccreditations,
      22,
      ac('revoke_accreditation', { accreditation_id: '4', schema_id: '1', role: 'ECOSYSTEM', vs_id: '8' })
    )
    expect(await roots(1, 21)).toEqual([BigInt(4), BigInt(5)])
    expect(await roots(1, 22)).toEqual([BigInt(5)])
    expect((await items()).map((i) => i.event_type)).toEqual([
      'create_credential_schema',
      'create_root_accreditation',
      'create_root_accreditation',
      'revoke_accreditation',
    ])
  })

  test('the expiry item of an end block batch has no message and the END_BLOCK origin', async () => {
    await run(
      syncRootAccreditations,
      20,
      ac('create_root_accreditation', { accreditation_id: '4', schema_id: '1', role: 'ECOSYSTEM' })
    )
    await run(
      syncRootAccreditations,
      30,
      ac('expire_accreditation', { accreditation_id: '4', schema_id: '1', role: 'ECOSYSTEM', vs_id: '8' }),
      { origin: 'END_BLOCK', txIndex: null, txHash: null, msgIndex: null }
    )
    expect(await roots(1, 30)).toEqual([])
    const last = (await items()).at(-1)
    expect(last).toMatchObject({ origin: 'END_BLOCK', event_type: 'expire_accreditation', tx_hash: null })
    expect(last.changes.root_accreditation_ids).toEqual([])
  })

  test('the end of an entry of another role writes nothing', async () => {
    await run(
      syncRootAccreditations,
      20,
      ac('revoke_accreditation', { accreditation_id: '9', schema_id: '1', role: 'ISSUER', vs_id: '8' })
    )
    expect(await items()).toHaveLength(1)
    expect(await roots(1, 20)).toEqual([])
  })

  test('a schema the index does not hold stops the handler', async () => {
    await expect(
      run(
        syncRootAccreditations,
        20,
        ac('create_root_accreditation', { accreditation_id: '4', schema_id: '77', role: 'ECOSYSTEM' })
      )
    ).rejects.toThrow(/credential schema 77 is not indexed/)
  })
})
