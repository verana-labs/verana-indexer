import { toBech32 } from '@cosmjs/encoding'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { genesisSource } from '../../../src/core/activity/item_writer'
import { writeEntity } from '../../../src/core/activity/write_entity'
import type { ChainEvent, DecodedMsg, EntityDef, Fields } from '../../../src/core/types'
import { GOVERNANCE_FRAMEWORK_VERSION } from '../../../src/modules/co/entities'
import { CREDENTIAL_SCHEMA } from '../../../src/modules/cs/entities'
import { jsonSchemaOf, putJsonSchema } from '../../../src/modules/cs/json_store'
import { ECOSYSTEM } from '../../../src/modules/ec/entities'
import { closeVsRow, openVsRow, vsRowsOf } from '../../../src/modules/ec/vs_history'
import { VERIFIABLE_SERVICE } from '../../../src/modules/vs/entities'
import { EXCHANGE_RATE, EXCHANGE_RATE_AUTHORIZATION } from '../../../src/modules/xr/entities'
import { blockCtx, chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from '../core/harness'

let t: TestDb

const SEC = 1000000000n
const T0 = 1764597200n * SEC
const timeAt = (height: number): bigint => T0 + BigInt(height) * SEC + 123456789n
const addr = (n: number): string => toBech32('verana', new Uint8Array(20).fill(n))
const SIGNER = addr(1)
const FEEDER = addr(2)

beforeEach(async () => {
  t = await openTestDb({}, [])
})
afterEach(async () => {
  await t.close()
})

const _msg = (typeUrl: string, value: Record<string, unknown>): DecodedMsg => ({ typeUrl, value, inner: null })

interface Write {
  def: EntityDef
  id: number
  key?: string
  fields: Fields
  height: number
  msg?: DecodedMsg | null
  event?: ChainEvent
  genesis?: boolean
  signer?: string
}

async function write(w: Write) {
  return t.db.transaction(async (trx) => {
    const timeNs = timeAt(w.height)
    const event = w.event ?? chainEvent('x', {})
    const batch = txBatch(w.msg ?? null, { events: [event], signer: w.signer ?? SIGNER })
    const source = w.genesis
      ? genesisSource(blockCtx(t, trx, w.height, timeNs), w.height, timeNs)
      : handlerCtx(t, trx, w.height, timeNs, batch, event)
    const { item } = await writeEntity(source, w.def, w.id, w.key ?? String(w.id), w.fields)
    await t.items.flush(trx)
    return item
  })
}

const putVs = (id: number, owner: number, height = 1) =>
  t.db.transaction((trx) =>
    t.store.write(trx, VERIFIABLE_SERVICE, id, height, {
      id,
      corporation_id: owner,
      vid: `did:example:${id}`,
      vs_account: '',
      msg_types: [],
      period: null,
      spend_limit: [],
      fee_spend_limit: [],
      created: T0,
      modified: T0,
    })
  )

const ecosystem = (id: number, vsId: number): Fields => ({
  id,
  vs_id: vsId,
  created: T0,
  archived: false,
  language: 'en',
  active_version: 1,
  acceptance_deadline: null,
  archived_at: null,
  creation_fee: { denom: 'uvna', amount: '3000000' },
})

describe('ecosystem items and routing', () => {
  test('the create item carries the stored state, links the entry and its owner, and sets modified', async () => {
    await putVs(8, 4)
    const item = await write({ def: ECOSYSTEM, id: 2, fields: ecosystem(2, 8), height: 10 })
    expect(item.changes).toEqual({
      id: '2',
      vs_id: '8',
      created: '2025-12-01T13:53:20Z',
      archived: false,
      language: 'en',
      active_version: 1,
      acceptance_deadline: null,
      archived_at: null,
      creation_fee: { denom: 'uvna', amount: '3000000' },
      modified: '2025-12-01T13:53:30.123456789Z',
    })
    expect(item.previous).toEqual({})
    expect(item.routing).toMatchObject({ vsIds: [8], corporationIds: [4], corpAll: false, network: false })
    expect(item.routing.accounts).toEqual([SIGNER])
  })

  test('a move links the former entry from the event and the owners of both entries', async () => {
    await putVs(8, 4)
    await putVs(9, 5)
    await write({ def: ECOSYSTEM, id: 2, fields: ecosystem(2, 8), height: 10 })
    const item = await write({
      def: ECOSYSTEM,
      id: 2,
      fields: { vs_id: 9 },
      height: 20,
      event: chainEvent('update_ecosystem', { former_vs_id: '8', vs_id: '9' }),
    })
    expect(item.changes).toEqual({ vs_id: '9', modified: '2025-12-01T13:53:40.123456789Z' })
    expect(item.previous).toEqual({ vs_id: '8', modified: '2025-12-01T13:53:30.123456789Z' })
    expect(item.routing).toMatchObject({ vsIds: [8, 9], corporationIds: [4, 5] })
  })

  test('archive and unarchive carry archived_at with sub-second time, then null', async () => {
    await putVs(8, 4)
    await write({ def: ECOSYSTEM, id: 2, fields: ecosystem(2, 8), height: 10 })
    const archived = await write({
      def: ECOSYSTEM,
      id: 2,
      fields: { archived: true, archived_at: timeAt(20) },
      height: 20,
    })
    expect(archived.changes).toMatchObject({ archived: true, archived_at: '2025-12-01T13:53:40.123456789Z' })
    expect(archived.previous).toMatchObject({ archived: false, archived_at: null })
    const back = await write({ def: ECOSYSTEM, id: 2, fields: { archived: false, archived_at: null }, height: 30 })
    expect(back.changes).toMatchObject({ archived: false, archived_at: null })
    const row = await t.store.get(t.db, ECOSYSTEM, 2, 30)
    expect(row?.fields).toMatchObject({
      archived: false,
      archived_at: null,
      creation_fee: { denom: 'uvna', amount: '3000000' },
    })
  })

  test('a genesis ecosystem has previous {} and no creation fee', async () => {
    await putVs(8, 4)
    const item = await write({
      def: ECOSYSTEM,
      id: 3,
      fields: { ...ecosystem(3, 8), creation_fee: null, active_version: 4, acceptance_deadline: T0 },
      height: 1,
      genesis: true,
    })
    expect(item.origin).toBe('GENESIS')
    expect(item.previous).toEqual({})
    expect(item.changes).toMatchObject({
      creation_fee: null,
      active_version: 4,
      acceptance_deadline: '2025-12-01T13:53:20Z',
    })
  })

  test('the version of an ecosystem links the ecosystem entry, not a corporation', async () => {
    await putVs(8, 4)
    await write({ def: ECOSYSTEM, id: 2, fields: ecosystem(2, 8), height: 10 })
    const item = await write({
      def: GOVERNANCE_FRAMEWORK_VERSION,
      id: 11,
      fields: { id: 11, ecosystem_id: 2, corporation_id: null, created: T0, version: 1, active_since: T0 },
      height: 10,
    })
    expect(item.routing).toMatchObject({ vsIds: [8], corporationIds: [4], corpAll: false })
    const corporation = await write({
      def: GOVERNANCE_FRAMEWORK_VERSION,
      id: 12,
      fields: { id: 12, ecosystem_id: null, corporation_id: 4, created: T0, version: 1, active_since: T0 },
      height: 10,
    })
    expect(corporation.routing).toMatchObject({ corporationIds: [4], corpAll: true })
  })
})

describe('credential schema items and the json side table', () => {
  const schema = (id: number): Fields => ({
    id,
    ecosystem_id: 2,
    created: T0,
    archived: false,
    issuer_grantor_accreditation_validity_period: 365,
    verifier_grantor_accreditation_validity_period: 365,
    issuer_accreditation_validity_period: 365,
    verifier_accreditation_validity_period: 180,
    holder_accreditation_validity_period: 0,
    issuer_onboarding_mode: 'ISSUER_ONBOARDING_MODE_OPEN',
    verifier_onboarding_mode: 'VERIFIER_ONBOARDING_MODE_CREDENTIAL',
    verifier_credential_schema_ids: [3, 1],
    holder_onboarding_mode: 'HOLDER_ONBOARDING_MODE_ISSUER_ONBOARDING_PROCESS',
    subject_kind: 'SUBJECT_KIND_SERVICE',
    presentation_mode: 'PRESENTATION_MODE_PUBLIC',
    credential_format: 'CREDENTIAL_FORMAT_SD_JWT',
    credential_anchoring: 'CREDENTIAL_ANCHORING_DIGEST',
    presentation_validity_period: 2592000,
    pricing_asset_type: 'FIAT',
    pricing_asset: 'USD',
    digest_algorithm: 'sha384',
    root_accreditation_ids: [],
    json_schema_id: 'vpr:verana:v:cs:5',
    title: 'T',
    description: 'D',
    json_schema_digest_sri: `sha384-${'A'.repeat(64)}`,
    ecs_kind: null,
    archived_at: null,
  })

  test('create item: ids as strings in stored order, durations, the schema text as a derived item field', async () => {
    await putVs(8, 4)
    await write({ def: ECOSYSTEM, id: 2, fields: ecosystem(2, 8), height: 5 })
    const text = '{"$id":"vpr:verana:v:cs:5","title":"T"}'
    const item = await t.db.transaction(async (trx) => {
      const event = chainEvent('create_credential_schema', { schema_id: '5' })
      const ctx = handlerCtx(t, trx, 10, timeAt(10), txBatch(null, { events: [event], signer: SIGNER }), event)
      await putJsonSchema(trx, { schemaId: 5, jsonSchema: text, height: 10 })
      const { item } = await writeEntity(ctx, CREDENTIAL_SCHEMA, 5, '5', schema(5))
      await t.items.emit(ctx, CREDENTIAL_SCHEMA, 5, '5', { json_schema: text })
      await t.items.flush(trx)
      return item
    })
    expect(item.changes).toMatchObject({
      id: '5',
      ecosystem_id: '2',
      verifier_credential_schema_ids: ['3', '1'],
      root_accreditation_ids: [],
      presentation_validity_period: '2592000s',
      pricing_asset_type: 'FIAT',
      ecs_kind: null,
      holder_accreditation_validity_period: 0,
    })
    expect(item.routing).toMatchObject({ vsIds: [8], corporationIds: [4] })
    const row = await t.store.get(t.db, CREDENTIAL_SCHEMA, 5, 10)
    expect(row?.fields.verifier_credential_schema_ids).toEqual([3n, 1n])
    const stored = (await t.db('activity_items').where('entity_type', 'CREDENTIAL_SCHEMA').orderBy('id')) as {
      changes: Fields
    }[]
    expect(stored[1].changes).toEqual({ json_schema: text, modified: '2025-12-01T13:53:30.123456789Z' })
  })

  test('the store has no json_schema column: a write of it fails', async () => {
    await expect(
      t.db.transaction((trx) => t.store.write(trx, CREDENTIAL_SCHEMA, 5, 10, { json_schema: '{}' }))
    ).rejects.toThrow(/unknown field "json_schema"/)
  })

  test('the schema text is written once and is visible from its height on', async () => {
    await t.db.transaction((trx) => putJsonSchema(trx, { schemaId: 5, jsonSchema: '{"a":"é\\u0001"}', height: 10 }))
    expect(await jsonSchemaOf(t.db, 5, 9)).toBeNull()
    expect(await jsonSchemaOf(t.db, 5, 10)).toBe('{"a":"é\\u0001"}')
    expect(await jsonSchemaOf(t.db, 5, 99)).toBe('{"a":"é\\u0001"}')
    expect(await jsonSchemaOf(t.db, 6, 99)).toBeNull()
    await expect(
      t.db.transaction((trx) => putJsonSchema(trx, { schemaId: 5, jsonSchema: '{}', height: 11 }))
    ).rejects.toThrow()
  })

  test('verifier ids round trip as int8 in order, and an update replaces them', async () => {
    await putVs(8, 4)
    await write({ def: ECOSYSTEM, id: 2, fields: ecosystem(2, 8), height: 5 })
    await write({ def: CREDENTIAL_SCHEMA, id: 5, fields: schema(5), height: 10 })
    const update = await write({
      def: CREDENTIAL_SCHEMA,
      id: 5,
      fields: {
        verifier_credential_schema_ids: [],
        presentation_validity_period: 0,
        holder_accreditation_validity_period: 30,
      },
      height: 20,
    })
    expect(update.changes).toMatchObject({ verifier_credential_schema_ids: [], presentation_validity_period: '0s' })
    expect(update.previous).toMatchObject({
      verifier_credential_schema_ids: ['3', '1'],
      presentation_validity_period: '2592000s',
    })
  })
})

describe('exchange rates and authorizations', () => {
  const rate = (over: Fields = {}): Fields => ({
    id: 2,
    base_asset_type: 'FIAT',
    base_asset: 'SYP',
    quote_asset_type: 'FIAT',
    quote_asset: 'KHR',
    rate: '18446744073709551615',
    rate_scale: 6,
    validity_duration: 3600,
    expires: T0 + 3600n * SEC,
    state: false,
    updated: T0,
    last_feeder: null,
    created_at: timeAt(10),
    created_height: 10,
    ...over,
  })

  test('network scope, the signer as the only account, uint64 rate exact, no modified', async () => {
    const created = await write({ def: EXCHANGE_RATE, id: 2, fields: rate(), height: 10 })
    expect(created.routing).toMatchObject({ network: true, vsIds: [], corporationIds: [] })
    expect(created.routing.accounts).toEqual([SIGNER])
    expect(created.changes).toMatchObject({
      rate: '18446744073709551615',
      expires: '2025-12-01T14:53:20Z',
      state: false,
      last_feeder: null,
      validity_duration: '3600s',
    })
    expect(created.changes).not.toHaveProperty('modified')
    expect(created.changes).not.toHaveProperty('created_at')
    expect(created.changes).not.toHaveProperty('created_height')
    const update = await write({
      def: EXCHANGE_RATE,
      id: 2,
      fields: { rate: '5', last_feeder: FEEDER, expires: T0 + 7200n * SEC },
      height: 20,
      signer: FEEDER,
    })
    expect(update.changes).toEqual({ rate: '5', last_feeder: FEEDER, expires: '2025-12-01T15:53:20Z' })
    expect(update.previous).toEqual({
      rate: '18446744073709551615',
      last_feeder: null,
      expires: '2025-12-01T14:53:20Z',
    })
    expect(update.routing.accounts).toEqual([FEEDER])
  })

  test('the expired and usable item values are derived fields an item may carry', async () => {
    await write({ def: EXCHANGE_RATE, id: 2, fields: rate(), height: 10 })
    const item = await t.db.transaction(async (trx) => {
      const ctx = blockCtx(t, trx, 30, timeAt(30))
      const out = await t.items.emit(
        { ctx, origin: 'END_BLOCK', height: 30, timeNs: timeAt(30), batch: null, event: null },
        EXCHANGE_RATE,
        2,
        '2',
        {
          expired: true,
          usable: false,
        }
      )
      await t.items.flush(trx)
      return out
    })
    expect(item.changes).toEqual({ expired: true, usable: false })
    expect(item.routing.network).toBe(true)
    expect(item.signer).toBeNull()
  })

  const auth = (over: Fields = {}): Fields => ({
    xr_id: 7,
    feeder: FEEDER,
    expiration: T0 + 86400n * SEC,
    min_interval: 0,
    max_deviation_bps: 1000,
    granted_at: timeAt(10),
    granted_height: 10,
    last_update_at: null,
    last_update_height: null,
    ...over,
  })
  const KEY = `7/${FEEDER}`

  test('a grant over a live key ends the row REPLACED and opens a new entry; a revoke ends it REVOKED', async () => {
    const first = await t.db.transaction(async (trx) => {
      const id = await t.store.newEntry(trx, EXCHANGE_RATE_AUTHORIZATION, KEY)
      await t.store.write(trx, EXCHANGE_RATE_AUTHORIZATION, id, 10, auth())
      return id
    })
    expect(await t.store.liveKey(t.db, EXCHANGE_RATE_AUTHORIZATION, KEY)).toBe(first)

    const second = await t.db.transaction(async (trx) => {
      const live = await t.store.liveKey(trx, EXCHANGE_RATE_AUTHORIZATION, KEY)
      expect(live).toBe(first)
      await t.store.write(trx, EXCHANGE_RATE_AUTHORIZATION, first, 20, {
        deleted: true,
        deleted_at: timeAt(20),
        deleted_height: 20,
        end_reason: 'REPLACED',
        deleted_tx_hash: 'AB',
      })
      const id = await t.store.newEntry(trx, EXCHANGE_RATE_AUTHORIZATION, KEY)
      await t.store.write(
        trx,
        EXCHANGE_RATE_AUTHORIZATION,
        id,
        20,
        auth({ granted_at: timeAt(20), granted_height: 20, max_deviation_bps: 0 })
      )
      return id
    })
    expect(second).toBeGreaterThan(first)
    expect(await t.store.liveKey(t.db, EXCHANGE_RATE_AUTHORIZATION, KEY)).toBe(second)

    const revoked = await write({
      def: EXCHANGE_RATE_AUTHORIZATION,
      id: second,
      key: KEY,
      fields: {
        deleted: true,
        deleted_at: timeAt(30),
        deleted_height: 30,
        end_reason: 'REVOKED',
        deleted_tx_hash: 'CD',
      },
      height: 30,
    })
    expect(revoked.entityKey).toBe(KEY)
    expect(revoked.changes).toMatchObject({ deleted: true, deleted_height: '30', end_reason: 'REVOKED' })
    expect(revoked.previous).toMatchObject({ deleted: false, end_reason: null })
    expect(await t.store.liveKey(t.db, EXCHANGE_RATE_AUTHORIZATION, KEY)).toBeNull()

    const third = await t.db.transaction(async (trx) => t.store.newEntry(trx, EXCHANGE_RATE_AUTHORIZATION, KEY))
    expect(third).toBeGreaterThan(second)

    const all = await t.store.list(t.db, EXCHANGE_RATE_AUTHORIZATION, { includeDeleted: true }, 40, { limit: 10 })
    expect(all.map((v) => [v.entryId, v.fields.end_reason])).toEqual([
      [first, 'REPLACED'],
      [second, 'REVOKED'],
    ])
    const live = await t.store.list(t.db, EXCHANGE_RATE_AUTHORIZATION, {}, 40, { limit: 10 })
    expect(live).toEqual([])
    const atGrant = await t.store.list(t.db, EXCHANGE_RATE_AUTHORIZATION, {}, 10, { limit: 10 })
    expect(atGrant.map((v) => [v.entryId, v.key, v.fields.max_deviation_bps])).toEqual([[first, KEY, 1000]])
  })

  test('the item of a row is keyed by the entity key `<xr_id>/<feeder>`', async () => {
    const a = await t.db.transaction(async (trx) => {
      const id = await t.store.newEntry(trx, EXCHANGE_RATE_AUTHORIZATION, KEY)
      return id
    })
    const item = await write({ def: EXCHANGE_RATE_AUTHORIZATION, id: a, key: KEY, fields: auth(), height: 10 })
    expect(item.entityKey).toBe(KEY)
    expect(item.changes).toMatchObject({
      xr_id: '7',
      feeder: FEEDER,
      min_interval: '0s',
      max_deviation_bps: 1000,
    })
    expect(item.changes).not.toHaveProperty('deleted')
    expect(item.routing).toMatchObject({ network: true })
  })
})

describe('ecosystem_vs_history', () => {
  const run = <T>(fn: Parameters<typeof t.db.transaction<T>>[0]) => t.db.transaction(fn)

  test('open, close, move again: rows oldest first, as the response block sees them', async () => {
    await run((trx) => openVsRow(trx, { ecosystemId: 2, vsId: 8, at: T0, height: 10 }))
    await run((trx) =>
      closeVsRow(trx, { ecosystemId: 2, at: T0 + 10n * SEC, height: 20, transitionUntil: T0 + 100n * SEC })
    )
    await run((trx) => openVsRow(trx, { ecosystemId: 2, vsId: 9, at: T0 + 10n * SEC, height: 20 }))

    const at = async (height: number) =>
      (await vsRowsOf(t.db, [2], height)).map((r) => [r.vsId, r.fromHeight, r.untilHeight, r.until, r.transitionUntil])
    expect(await at(9)).toEqual([])
    expect(await at(10)).toEqual([[8, 10, null, null, null]])
    expect(await at(19)).toEqual([[8, 10, null, null, null]])
    expect(await at(20)).toEqual([
      [8, 10, 20, T0 + 10n * SEC, T0 + 100n * SEC],
      [9, 20, null, null, null],
    ])
  })

  test('one open row per ecosystem, and the closing columns go together', async () => {
    await run((trx) => openVsRow(trx, { ecosystemId: 2, vsId: 8, at: T0, height: 10 }))
    await expect(run((trx) => openVsRow(trx, { ecosystemId: 2, vsId: 9, at: T0, height: 11 }))).rejects.toThrow(
      /ecosystem_vs_history_open_idx/
    )
    await expect(run((trx) => trx('ecosystem_vs_history').update({ until_at: '5' }))).rejects.toThrow(/check/i)
    expect(await run((trx) => closeVsRow(trx, { ecosystemId: 3, at: 1n, height: 1, transitionUntil: 1n }))).toBeNull()
  })
})
