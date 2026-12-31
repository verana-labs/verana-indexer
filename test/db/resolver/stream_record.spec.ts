import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { listChanges } from '../../../src/api/verifiable-trust/changes'
import { sqlPorts } from '../../../src/api/verifiable-trust/sql_ports'
import { ensureBlockPartitions } from '../../../src/core/store/partitions'
import { vtSchemas } from '../../../src/resolver/schemas'
import { readBlockPairs, readRecord, recordEnvelopes, renderEnvelope } from '../../../src/resolver/stream'
import { openTestDb } from '../core/harness'

// The recorder over the versioned tables: the envelopes a block writes, read back with the corporation bits expanded

let t: Awaited<ReturnType<typeof openTestDb>>

const SEC = 1_000_000_000
const timeOf = (h: number): string => String(1_700_000_000 * SEC + h * 6 * SEC)

beforeEach(async () => {
  t = await openTestDb()
  await t.db.raw(
    "UPDATE indexer_state SET vpr_id = 'vna-test', processed_height = 9, chain_applied_height = 10 WHERE id = 1"
  )
  await t.db('segments').insert({ seq: 1, chain_id: 'c', kind: 'FIRST', initial_height: '1', genesis_time_ns: '1' })
  const trx = await t.db.transaction()
  await ensureBlockPartitions(trx, 10, 1_000_000)
  for (const h of [9, 10]) {
    await trx('blocks').insert({ height: String(h), time_ns: timeOf(h), hash: `h${h}`, tx_count: 0, segment: 1 })
  }
  await trx.commit()
})
afterEach(async () => {
  await t.close()
})

const corporation = (id: number, vsId: number, over: Record<string, unknown> = {}) => ({
  entry_id: String(id),
  id: String(id),
  policy_address: `verana1p${id}`,
  created: '1',
  language: 'en',
  vs_id: String(vsId),
  active_version: 1,
  sponsor_corporation_id: null,
  accepted_ngf_version: 1,
  modified: '1',
  ...over,
})

const service = (id: number, corporationId: number, vid: string, over: Record<string, unknown> = {}) => ({
  entry_id: String(id),
  id: String(id),
  corporation_id: String(corporationId),
  vid,
  vs_account: '',
  msg_types: [],
  spend_limit: '[]',
  fee_spend_limit: '[]',
  created: '1',
  modified: '1',
  ...over,
})

// A version row valid from `from` until `to` (null: current)
const version = (row: Record<string, unknown>, from: number, to: number | null) => ({
  ...row,
  valid_from: String(from),
  valid_to: to === null ? null : String(to),
})

let itemId = 0
async function event(
  height: number,
  module: string,
  type: string,
  attrs: Record<string, string>,
  routing: { vsIds?: number[]; corporationIds?: number[] } = {}
) {
  itemId++
  await t.db('activity_items').insert({
    id: String(itemId),
    height: String(height),
    time_ns: timeOf(height),
    origin: 'TX',
    tx_hash: itemId.toString(16).toUpperCase().padStart(64, '0'),
    msg_index: 0,
    event_module: module,
    event_type: type,
    attributes: JSON.stringify(attrs),
    entity_type: 'VERIFIABLE_SERVICE',
    entity_key: attrs.vs_id ?? '0',
    vs_ids: `{${(routing.vsIds ?? []).join(',')}}`,
    corporation_ids: `{${(routing.corporationIds ?? []).join(',')}}`,
  })
}

async function world() {
  await t
    .db('corporation_v')
    .insert([
      version(corporation(1, 1), 1, null),
      version(corporation(2, 2), 1, 10),
      version(corporation(2, 2, { sponsor_corporation_id: '1', modified: '10' }), 10, null),
    ])
  await t.db('verifiable_service_v').insert([
    version(service(1, 1, 'did:web:eco.test'), 1, null),
    version(service(2, 2, 'did:web:a.test'), 1, 10),
    version(
      service(2, 2, 'did:web:a.test', {
        vs_account: 'verana1newaccount',
        msg_types: ['MSG_TYPE_DELEGATE_ACCOUNT_AUTHZ'],
        period: '3600',
      }),
      10,
      null
    ),
    version(service(3, 2, 'did:web:b.test'), 1, null),
  ])
  await t.db('vid_history').insert([
    { vs_id: '1', vid: 'did:web:eco.test', acquired_at: '1', acquired_height: '1' },
    { vs_id: '2', vid: 'did:web:a.test', acquired_at: '1', acquired_height: '1' },
    { vs_id: '3', vid: 'did:web:b.test', acquired_at: '1', acquired_height: '1' },
  ])
  await t
    .db('entity_metric_changes')
    .insert({ kind: 'VERIFIABLE_SERVICE', id: '2', metric: 'issued', height: '10', value: '1' })
}

const accreditationRow = (id: number, vsId: number) => ({
  entry_id: String(id),
  id: String(id),
  schema_id: '1',
  role: 'ISSUER',
  vs_id: String(vsId),
  created: '1',
  effective_from: '1',
  validation_fees: '0',
  issuance_fees: '0',
  verification_fees: '0',
  onboarding_state: 'VALIDATED',
  onboarding_last_state_change: '1',
  onboarding_fees: '0',
  onboarding_deposit: '0',
  onboarding_funding_account: '',
  onboarding_summary_digest: '',
  issuance_fee_discount: '0',
  verification_fee_discount: '0',
  modified: '1',
})

async function record(fetches: string[] = []) {
  const trx = await t.db.transaction()
  try {
    const out = await recordEnvelopes(trx, 10, fetches)
    await trx.commit()
    return out
  } catch (error) {
    await trx.rollback()
    throw error
  }
}

describe('recordEnvelopes', () => {
  test('service and statistics of the current identifier, the corporation bit stored once for the corporation', async () => {
    await world()
    await event(10, 'vs', 'update_verifiable_service', { vs_id: '2' })
    await event(10, 'ac', 'credential_issuance', { schema_id: '9' }, { vsIds: [2] })
    await event(10, 'co', 'update_corporation', { corporation_id: '2' }, { corporationIds: [2] })
    const out = await record()
    expect(out.pairs.map((p) => `${p.vsId}|${p.did}`)).toEqual(['2|did:web:a.test'])
    expect(Object.keys(out.pairs[0].bits).sort()).toEqual(['service', 'statistics'])
    expect(out.pairs[0].bits.service).toEqual({
      vsAccount: 'verana1newaccount',
      msgTypes: ['MSG_TYPE_DELEGATE_ACCOUNT_AUTHZ'],
      period: '3600s',
      spendLimit: [],
      feeSpendLimit: [],
    })
    expect(out.pairs[0].bits.statistics).toMatchObject({ service: { issued: 1, verified: 0 }, accreditations: [] })
    expect(out.corporations.map((c) => `${c.corporationId}|${c.bit}`)).toEqual(['2|corporation'])

    const stored = await readRecord(t.db, 10)
    expect(stored.pairs).toHaveLength(1)
    expect(stored.corporations).toHaveLength(1)

    await t.db.raw('UPDATE indexer_state SET processed_height = 10 WHERE id = 1')
    const pairs = await readBlockPairs(t.db, 10)
    expect(pairs.map((p) => `${p.vsId}|${p.did}`)).toEqual(['2|did:web:a.test', '3|did:web:b.test'])
    const wire = pairs.map((p) => renderEnvelope(p, { corporation: true, service: true }))
    expect(wire[0]).toMatchObject({ did: 'did:web:a.test', corporation: true })
    expect(wire[0]?.triggers.map((x) => x.event?.type).sort()).toEqual([
      'update_corporation',
      'update_verifiable_service',
    ])
    expect(wire[1]).toMatchObject({ did: 'did:web:b.test', vsId: '3', corporation: true, service: false })
    expect(wire[1]?.triggers.map((x) => x.event?.type)).toEqual(['update_corporation'])
  })

  test('a block committed while a stored one is read changes none of its pairs', async () => {
    await world()
    await event(10, 'co', 'update_corporation', { corporation_id: '2' }, { corporationIds: [2] })
    await record()
    await t.db.raw('UPDATE indexer_state SET processed_height = 10 WHERE id = 1')
    // the rows of block 11 are there, the state row was read before
    await t.db('verifiable_service_v').where({ entry_id: '3' }).whereNull('valid_to').update({ valid_to: '11' })
    await t.db('verifiable_service_v').insert(version(service(3, 7, 'did:web:b.test'), 11, null))
    const pairs = await readBlockPairs(t.db, 10)
    expect(pairs.map((p) => `${p.vsId}|${p.did}`)).toEqual(['2|did:web:a.test', '3|did:web:b.test'])
  })

  // an item with no transaction: a genesis item or an end-block sweep
  async function bare(origin: 'GENESIS' | 'END_BLOCK', over: Record<string, unknown>) {
    itemId++
    await t.db('activity_items').insert({
      id: String(itemId),
      height: '10',
      time_ns: timeOf(10),
      origin,
      entity_type: 'VERIFIABLE_SERVICE',
      entity_key: '2',
      vs_ids: '{}',
      corporation_ids: '{}',
      ...over,
    })
  }

  test('the items of a genesis are a source of the channels an event of their entity is one, named by the kind GENESIS', async () => {
    await world()
    await bare('GENESIS', { vs_ids: '{2}', corporation_ids: '{2}', changes: JSON.stringify({ vs_account: 'x' }) })
    await bare('GENESIS', {
      entity_type: 'CORPORATION',
      entity_key: '2',
      vs_ids: '{}',
      corporation_ids: '{2}',
      changes: JSON.stringify({}),
    })
    const out = await record()
    const a = out.pairs.find((p) => p.vsId === '2')
    expect(out.pairs.map((p) => `${p.vsId}|${p.did}`)).toEqual(['2|did:web:a.test'])
    // the service entry sets service, not statistics (no event of the entity is a source of it)
    expect(Object.keys(a?.bits ?? {}).sort()).toEqual(['service'])
    expect(a?.triggers).toEqual([
      { kind: 'GENESIS', event: null, txHash: null, did: null, idx: 0, bits: expect.arrayContaining(['service']) },
    ])
    expect(out.corporations.map((c) => `${c.corporationId}|${c.bit}`)).toEqual(['2|corporation'])
    expect(out.corporations[0].triggers.map((x) => x.kind)).toEqual(['GENESIS'])
    expect(renderEnvelope(a as never, { service: true })?.triggers).toEqual([
      { kind: 'GENESIS', event: null, txHash: null, did: null },
    ])
  })

  test('an accreditation that a restart leaves out sets accreditations on its own entry, not on that of its validator', async () => {
    await world()
    await t.db('credential_schema_v').insert(version(schema(1, 4), 1, null))
    const held = { ...accreditationRow(5, 2), validator_accreditation_id: '4' }
    await t
      .db('accreditation_v')
      .insert([
        version(accreditationRow(4, 1), 1, null),
        version(held, 1, 10),
        version({ ...held, deleted: true, deleted_at: timeOf(10), deleted_height: '10' }, 10, null),
      ])
    await bare('GENESIS', {
      entity_type: 'ACCREDITATION',
      entity_key: '5',
      vs_ids: '{2,1}',
      corporation_ids: '{2}',
      changes: JSON.stringify({ deleted: true, deleted_height: '10', end_reason: 'GENESIS_REMOVED' }),
    })
    const out = await record()
    expect(out.pairs.map((p) => p.vsId)).toEqual(['2'])
    expect(out.pairs[0].bits.accreditations).toBe(true)
    expect(out.pairs[0].triggers.map((x) => x.kind)).toEqual(['GENESIS'])
  })

  test('a genesis item of a type no event of the stream changes sets nothing', async () => {
    await world()
    await bare('GENESIS', { entity_type: 'FEE_GRANT', entity_key: '2', vs_ids: '{2}', corporation_ids: '{2}' })
    expect(await record()).toEqual({ pairs: [], corporations: [] })
  })

  test('a first genesis has no block before it: every pair it seeds is new, with trust, identifiers and service set', async () => {
    await world()
    await t.db('blocks').where({ height: '9' }).delete()
    await bare('GENESIS', { vs_ids: '{2}' })
    await bare('GENESIS', { entity_key: '3', vs_ids: '{3}' })
    const out = await record()
    expect(out.pairs.map((p) => `${p.vsId}|${p.did}`)).toEqual(['2|did:web:a.test', '3|did:web:b.test'])
    for (const p of out.pairs) {
      expect(Object.keys(p.bits)).toEqual(expect.arrayContaining(['trust', 'identifiers', 'service']))
      // no credential before the block and none at it
      expect(p.bits).not.toHaveProperty('credentials')
      expect(p.triggers.map((x) => x.kind)).toEqual(['GENESIS'])
    }
  })

  test('a trust deposit in a first genesis sets no accreditations on an entry that has none', async () => {
    await world()
    await t.db('blocks').where({ height: '9' }).delete()
    await bare('GENESIS', { vs_ids: '{2}' })
    await bare('GENESIS', { entity_type: 'TRUST_DEPOSIT', entity_key: '2', corporation_ids: '{2}' })
    const [pair] = (await record()).pairs
    expect(pair.bits).toHaveProperty('identifiers')
    expect(pair.bits).not.toHaveProperty('accreditations')
  })

  test('a segment that starts above the last block of the one before is compared with that block', async () => {
    await world()
    await t
      .db('blocks')
      .where({ height: '9' })
      .update({ height: '7', time_ns: timeOf(7), hash: 'h7' })
    await t.db('segments').where({ seq: 1 }).update({ last_height: '7' })
    await t
      .db('segments')
      .insert({ seq: 2, chain_id: 'c', kind: 'EXPORTED', initial_height: '10', genesis_time_ns: timeOf(10) })
    await t.db.raw('UPDATE indexer_state SET processed_height = 7 WHERE id = 1')
    await bare('GENESIS', { vs_ids: '{2}' })
    await bare('GENESIS', { entity_key: '3', vs_ids: '{3}' })
    const out = await record(['did:web:a.test', 'did:web:b.test'])
    expect(out.pairs.map((p) => `${p.vsId}|${p.did}`)).toEqual(['2|did:web:a.test'])
    expect(Object.keys(out.pairs[0].bits)).toEqual(['service'])
  })

  test('a genesis with no item changes nothing, and its trigger comes before the events and the fetches', async () => {
    await world()
    await bare('GENESIS', { entity_key: '3', vs_ids: '{3}' })
    expect(await record()).toEqual({ pairs: [], corporations: [] })
    await bare('GENESIS', { vs_ids: '{2}' })
    await event(10, 'vs', 'update_verifiable_service', { vs_id: '2' })
    const out = await record(['did:web:a.test'])
    const a = out.pairs.find((p) => p.vsId === '2')
    expect(a?.triggers.map((x) => [x.kind, x.idx])).toEqual([
      ['GENESIS', 0],
      ['EVENT', 1],
    ])
  })

  test('an end-block sweep of an expired accreditation is a source with no transaction hash', async () => {
    await world()
    await t.db('credential_schema_v').insert(version(schema(1, 4), 1, null))
    const accreditation = {
      entry_id: '5',
      id: '5',
      schema_id: '1',
      role: 'ISSUER',
      vs_id: '2',
      created: '1',
      effective_from: timeOf(1),
      validation_fees: '0',
      issuance_fees: '0',
      verification_fees: '0',
      onboarding_state: 'VALIDATED',
      onboarding_last_state_change: '1',
      onboarding_fees: '0',
      onboarding_deposit: '0',
      onboarding_funding_account: '',
      onboarding_summary_digest: '',
      issuance_fee_discount: '0',
      verification_fee_discount: '0',
      modified: '1',
    }
    await t
      .db('accreditation_v')
      .insert([
        version(accreditation, 1, 10),
        version(
          { ...accreditation, deleted: true, deleted_at: timeOf(10), deleted_height: '10', end_reason: 'EXPIRED' },
          10,
          null
        ),
      ])
    await bare('END_BLOCK', {
      event_module: 'ac',
      event_type: 'expire_accreditation',
      attributes: JSON.stringify({ accreditation_id: '5' }),
      entity_type: 'ACCREDITATION',
      entity_key: '5',
      vs_ids: '{2}',
    })
    await bare('END_BLOCK', { event_module: 'di', event_type: 'expire_digest', attributes: JSON.stringify({}) })
    const out = await record()
    const a = out.pairs.find((p) => p.vsId === '2')
    expect(a?.bits.accreditations).toBe(true)
    expect(a?.triggers).toEqual([
      {
        kind: 'EVENT',
        event: { module: 'ac', type: 'expire_accreditation' },
        txHash: null,
        did: null,
        idx: 0,
        bits: expect.arrayContaining(['accreditations']),
      },
    ])
  })

  test('the same block recorded again leaves the same rows', async () => {
    await world()
    await event(10, 'vs', 'update_verifiable_service', { vs_id: '2' })
    await record()
    const first = await t.db('resolver_envelope').orderBy(['vs_id', 'did'])
    await record()
    expect(await t.db('resolver_envelope').orderBy(['vs_id', 'did'])).toEqual(first)
  })

  // Entry 3 rotates from did:web:b.test to did:web:b2.test at the block
  async function rotation() {
    await t.db('verifiable_service_v').where({ entry_id: '3' }).update({ valid_to: '10' })
    await t.db('verifiable_service_v').insert(version(service(3, 2, 'did:web:b2.test'), 10, null))
    await t
      .db('vid_history')
      .where({ vs_id: '3' })
      .update({ replaced_at: timeOf(10), replaced_height: '10', transition_until: timeOf(50) })
    await t
      .db('vid_history')
      .insert({ vs_id: '3', vid: 'did:web:b2.test', acquired_at: timeOf(10), acquired_height: '10' })
    await event(10, 'vs', 'rotate_verifiable_identifier', {
      vs_id: '3',
      former: 'did:web:b.test',
      vid: 'did:web:b2.test',
    })
  }

  test('a new pair whose entry has no accreditation: no accreditations at a slash of its corporation', async () => {
    await world()
    await rotation()
    await t.db('trust_deposit_v').insert(
      version(
        {
          entry_id: '2',
          corporation_id: '2',
          tu: '5',
          fiat_cost: '5',
          unrepaid_slash: '3',
          unrepaid_fiat: '0',
          slash_count: 1,
          excluded: false,
        },
        10,
        null
      )
    )
    await event(10, 'td', 'slash_trust_deposit', { corporation_id: '2' }, { corporationIds: [2] })
    const out = await record()
    expect(out.corporations.map((c) => [c.corporationId, c.bit])).toEqual([['2', 'corporation']])
    const bits = out.pairs.find((p) => p.did === 'did:web:b2.test')?.bits
    expect(Object.keys(bits ?? {}).sort()).toEqual(['identifiers', 'trust'])
  })

  test('a new pair whose entry loses its ecosystem at the block: no ecosystems on it, set on the former one', async () => {
    await world()
    await rotation()
    await t.db('ecosystem_v').insert([version(ecosystem({ vs_id: '3' }), 1, 10), version(ecosystem(), 10, null)])
    await t.db('ecosystem_vs_history').insert([
      {
        ecosystem_id: '4',
        vs_id: '3',
        from_at: timeOf(1),
        from_height: '1',
        until_at: timeOf(10),
        until_height: '10',
        transition_until: timeOf(10),
      },
      { ecosystem_id: '4', vs_id: '1', from_at: timeOf(10), from_height: '10' },
    ])
    await event(10, 'ec', 'update_ecosystem', { ecosystem_id: '4' })
    const { pairs } = await record()
    const bits = (did: string) => pairs.find((p) => p.did === did)?.bits
    expect(bits('did:web:b2.test')).toHaveProperty('identifiers')
    expect(bits('did:web:b2.test')).not.toHaveProperty('ecosystems')
    expect(bits('did:web:b.test')).toHaveProperty('ecosystems', true)
    expect(bits('did:web:eco.test')).toHaveProperty('ecosystems', true)
  })

  test('a rotation sets identifiers and trust on both identifiers, the new one with no match member', async () => {
    await world()
    await rotation()
    const out = await record(['did:web:b2.test'])
    expect(out.pairs.map((p) => `${p.vsId}|${p.did}`)).toEqual(['3|did:web:b.test', '3|did:web:b2.test'])
    const [former, current] = out.pairs
    expect(former.bits.identifiers).toBe(true)
    expect(current.bits.identifiers).toBe(true)
    expect(former.bits.trust).toMatchObject({ match: 'FORMER', vsId: '3' })
    expect(current.bits.trust).toMatchObject({ trusted: false, failure: { code: 'DID_DOCUMENT_NOT_FETCHED' } })
    expect((current.bits.trust as Record<string, unknown>).match).toBeUndefined()
    expect(current.triggers.map((x) => x.kind)).toEqual(['EVENT', 'FETCH'])
    expect(former.triggers.map((x) => x.kind)).toEqual(['EVENT'])
  })

  const schema = (id: number, ecosystemId: number, over: Record<string, unknown> = {}) => ({
    entry_id: String(id),
    id: String(id),
    ecosystem_id: String(ecosystemId),
    created: '1',
    archived: false,
    issuer_grantor_accreditation_validity_period: 0,
    verifier_grantor_accreditation_validity_period: 0,
    issuer_accreditation_validity_period: 0,
    verifier_accreditation_validity_period: 0,
    holder_accreditation_validity_period: 0,
    issuer_onboarding_mode: 'OPEN',
    verifier_onboarding_mode: 'OPEN',
    verifier_credential_schema_ids: [],
    holder_onboarding_mode: 'OPEN',
    subject_kind: 'SUBJECT_KIND_PERSON',
    presentation_mode: 'NONE',
    credential_format: 'W3C',
    credential_anchoring: 'NONE',
    presentation_validity_period: 0,
    pricing_asset_type: 'COIN',
    pricing_asset: 'uvna',
    digest_algorithm: 'sha384',
    root_accreditation_ids: [],
    json_schema_id: 'x',
    title: 't',
    description: 'd',
    json_schema_digest_sri: 'sha384-x',
    modified: '1',
    ...over,
  })

  const ecosystem = (over: Record<string, unknown> = {}) => ({
    entry_id: '4',
    id: '4',
    vs_id: '1',
    created: '1',
    archived: false,
    language: 'en',
    active_version: 1,
    modified: '1',
    ...over,
  })

  test('an ecosystem archived and a schema created: ecosystems of its entry; a VTJSC record it names: presentations', async () => {
    await world()
    await t.db('ecosystem_v').insert([version(ecosystem(), 1, 10), version(ecosystem({ archived: true }), 10, null)])
    await t.db('ecosystem_vs_history').insert({ ecosystem_id: '4', vs_id: '1', from_at: timeOf(1), from_height: '1' })
    await t.db('credential_schema_v').insert([version(schema(1, 4), 1, null), version(schema(2, 4), 10, null)])
    await t.db('vtjsc_record_v').insert([
      {
        url: 'https://eco.test/s1.json',
        valid_from: '1',
        valid_to: '10',
        resolves: true,
        vpr_ref: 'vpr:x:cs:1',
        vpr_schema_id: '1',
        listed_from: JSON.stringify({ '4': 1 }),
        digest_sri: 'sha384-a',
        signer_did: 'did:web:eco.test',
        proof_valid: true,
      },
      {
        url: 'https://eco.test/s1.json',
        valid_from: '10',
        resolves: true,
        error: 'UNREACHABLE',
        vpr_ref: 'vpr:x:cs:1',
        vpr_schema_id: '1',
        listed_from: JSON.stringify({ '4': 1 }),
        digest_sri: 'sha384-a',
        signer_did: 'did:web:eco.test',
        proof_valid: true,
      },
    ])
    await t.db('did_evaluation_v').insert({ did: 'did:web:a.test', valid_from: '1' })
    await t.db('did_credential').insert({
      did: 'did:web:a.test',
      eval_from: '1',
      ord: 0,
      identity_sha256: 'x',
      format: 'W3C_VTC',
      vtjsc_url: 'https://eco.test/s1.json',
    })
    await event(10, 'ec', 'archive_ecosystem', { ecosystem_id: '4' })
    await event(10, 'cs', 'create_credential_schema', { schema_id: '2' })
    const out = await record(['did:web:a.test'])
    const eco = out.pairs.find((p) => p.vsId === '1')
    expect(eco?.bits.ecosystems).toBe(true)
    expect(eco?.bits.presentations).toBe(true)
    expect(eco?.triggers.map((x) => x.kind).sort()).toEqual(['EVENT', 'EVENT', 'FETCH'])
    expect(out.pairs.find((p) => p.vsId === '2')?.bits.ecosystems).toBeUndefined()
  })

  const framework = (id: number, number: number, of: Record<string, string>, over: Record<string, unknown> = {}) => ({
    entry_id: String(id),
    id: String(id),
    corporation_id: null,
    ecosystem_id: null,
    ...of,
    created: '1',
    version: number,
    active_since: '1',
    acceptance_deadline: null,
    ...over,
  })

  const ecosystem4 = async (rows: Record<string, unknown>[]) => {
    await t.db('ecosystem_v').insert(rows)
    await t.db('ecosystem_vs_history').insert({ ecosystem_id: '4', vs_id: '1', from_at: timeOf(1), from_height: '1' })
  }

  // the channels of a governance framework owner that a block sets
  const ownerChannels = (out: Awaited<ReturnType<typeof record>>) => ({
    ecosystem: out.pairs.some((p) => p.bits.ecosystems === true),
    corporation: out.corporations.some((x) => x.bit === 'corporation'),
  })

  test.each<{ owner: string; of: Record<string, string>; module: string; type: string }>([
    { owner: 'ecosystem', of: { ecosystem_id: '4' }, module: 'ec', type: 'update_ecosystem' },
    { owner: 'corporation', of: { corporation_id: '1' }, module: 'co', type: 'update_corporation' },
  ])('a document added to a draft version of the $owner sets no channel, a source at the block or not', async (c) => {
    await world()
    await ecosystem4([version(ecosystem(), 1, null)])
    const { of } = c
    await t
      .db('governance_framework_version_v')
      .insert([version(framework(41, 1, of), 1, null), version(framework(42, 2, of, { active_since: null }), 1, null)])
    await t.db('governance_framework_document_v').insert(
      version(
        {
          entry_id: '51',
          id: '51',
          gfv_id: '42',
          created: '1',
          language: 'fr',
          url: 'https://eco.test/gf-fr.pdf',
          digest_sri: 'sha384-b',
          modified: '1',
        },
        10,
        null
      )
    )
    await event(10, 'gf', 'add_governance_framework_document', of)
    expect(ownerChannels(await record())).toEqual({ ecosystem: false, corporation: false })
    await event(10, c.module, c.type, of)
    expect(ownerChannels(await record())).toEqual({ ecosystem: false, corporation: false })
  })

  test.each([
    'ecosystem',
    'corporation',
  ])('a version of the %s activated sets its channel, and a document added at the block is no source of it', async (owner) => {
    await world()
    const of: Record<string, string> = owner === 'ecosystem' ? { ecosystem_id: '4' } : { corporation_id: '1' }
    if (owner === 'ecosystem')
      await ecosystem4([version(ecosystem(), 1, 10), version(ecosystem({ active_version: 2 }), 10, null)])
    else {
      await t.db('corporation_v').where({ entry_id: '1' }).update({ valid_to: '10' })
      await t.db('corporation_v').insert(version(corporation(1, 1, { active_version: 2 }), 10, null))
    }
    await t
      .db('governance_framework_version_v')
      .insert([
        version(framework(41, 1, of), 1, null),
        version(framework(42, 2, of, { active_since: null }), 1, 10),
        version(framework(42, 2, of, { active_since: '10' }), 10, null),
      ])
    await event(10, 'gf', 'add_governance_framework_document', of)
    await event(10, 'gf', 'increase_active_governance_framework_version', of)
    const out = await record()
    expect(ownerChannels(out)).toEqual({ ecosystem: owner === 'ecosystem', corporation: owner === 'corporation' })
    const sources = [...out.pairs, ...out.corporations].flatMap((x) => x.triggers.map((s) => s.event?.type))
    expect([...new Set(sources)]).toEqual(['increase_active_governance_framework_version'])
  })

  test('the trust units of the statistics have 18 fractional digits, and the envelope conforms to its schema', async () => {
    await world()
    const deposit = (tu: string, from: number, to: number | null) =>
      version(
        {
          entry_id: '2',
          corporation_id: '2',
          tu,
          fiat_cost: tu,
          unrepaid_slash: '0',
          unrepaid_fiat: '0',
          slash_count: 0,
          excluded: false,
        },
        from,
        to
      )
    const part = (tu: string, from: number, to: number | null) => {
      const { corporation_id: _c, ...rest } = deposit(tu, from, to) as Record<string, unknown>
      return { ...rest, entry_id: '7', vs_id: '2', schema_id: '1', role: 'ISSUER', accreditation_ids: [] }
    }
    await t
      .db('trust_deposit_v')
      .insert([deposit('0.000000501001502002', 1, 10), deposit('12.000000503514042105', 10, null)])
    await t.db('participation_trust_deposit_v').insert([part('0.000000501001502002', 1, 10), part('2', 10, null)])
    await event(10, 'ac', 'credential_issuance', { schema_id: '1' }, { vsIds: [2], corporationIds: [2] })
    await record()
    await t.db.raw('UPDATE indexer_state SET processed_height = 10 WHERE id = 1')
    const pair = (await readBlockPairs(t.db, 10)).find((p) => p.vsId === '2')
    const wire = renderEnvelope(pair as never, { statistics: true })
    expect(wire?.statistics).toMatchObject({
      corporation: { id: '2', tu: '12.000000503514042105' },
      participations: [{ schemaId: '1', role: 'ISSUER', tu: '2.000000000000000000' }],
    })
    const conforms = vtSchemas().validator('changes.schema.json', 'ChangeEnvelope')
    expect([conforms(wire), conforms.errors]).toEqual([true, null])
  })

  test('a first mint creates the trust deposit: a change of the deposit alone', async () => {
    await world()
    await t.db('trust_deposit_v').insert(
      version(
        {
          entry_id: '1',
          corporation_id: '1',
          tu: '5',
          fiat_cost: '5',
          unrepaid_slash: '0',
          unrepaid_fiat: '0',
          slash_count: 0,
          excluded: false,
        },
        10,
        null
      )
    )
    await event(10, 'td', 'mint_trust_units', { corporation_id: '1' }, { corporationIds: [1] })
    await event(10, 'co', 'update_corporation', { corporation_id: '1' }, { corporationIds: [1] })
    const out = await record()
    expect(out.corporations.map((c) => [c.corporationId, c.bit])).toEqual([['1', 'corporationDeposit']])
  })

  test('a root accreditation of a schema: accreditations of its entry, not ecosystems', async () => {
    await world()
    await ecosystem4([version(ecosystem(), 1, null)])
    await t
      .db('credential_schema_v')
      .insert([version(schema(1, 4), 1, 10), version(schema(1, 4, { root_accreditation_ids: ['5'] }), 10, null)])
    await t.db('accreditation_v').insert(version({ ...accreditationRow(5, 1), role: 'ECOSYSTEM' }, 10, null))
    await event(10, 'ac', 'create_root_accreditation', { accreditation_id: '5', schema_id: '1', vs_id: '1' })
    await event(10, 'ec', 'update_ecosystem', { ecosystem_id: '4' })
    const bits = (await record()).pairs.find((p) => p.did === 'did:web:eco.test')?.bits
    expect(bits?.accreditations).toBe(true)
    expect(bits?.ecosystems).toBeUndefined()
  })

  test('an Accreditation entry created and a participation tu change: accreditations, and its deposit variant', async () => {
    await world()
    await t.db('credential_schema_v').insert(version(schema(1, 4), 1, null))
    const accreditation = {
      entry_id: '5',
      id: '5',
      schema_id: '1',
      role: 'ISSUER',
      vs_id: '2',
      created: '10',
      effective_from: timeOf(10),
      validation_fees: '0',
      issuance_fees: '0',
      verification_fees: '0',
      onboarding_state: 'VALIDATED',
      onboarding_last_state_change: '10',
      onboarding_fees: '0',
      onboarding_deposit: '0',
      onboarding_funding_account: '',
      onboarding_summary_digest: '',
      issuance_fee_discount: '0',
      verification_fee_discount: '0',
      modified: '10',
    }
    await t.db('accreditation_v').insert(version(accreditation, 10, null))
    const part = (tu: string, from: number, to: number | null) =>
      version(
        {
          entry_id: '7',
          vs_id: '2',
          schema_id: '1',
          role: 'ISSUER',
          tu,
          fiat_cost: tu,
          unrepaid_slash: '0',
          unrepaid_fiat: '0',
          slash_count: 0,
          excluded: false,
          accreditation_ids: [],
        },
        from,
        to
      )
    await t
      .db('participation_trust_deposit_v')
      .insert([part('1.000000000000000000', 1, 10), part('2.000000000000000000', 10, null)])
    await event(10, 'ac', 'validate_onboarding', { accreditation_id: '5' })
    const out = await record()
    const a = out.pairs.find((p) => p.vsId === '2')
    expect(a?.bits.accreditations).toBe(true)
    expect(a?.bits.accreditationsDeposit).toBe(true)
    expect(renderEnvelope(a as never, { accreditations: true })).toMatchObject({ accreditations: true })
    const plain = { ...(a as NonNullable<typeof a>), bits: { accreditationsDeposit: true } }
    expect(renderEnvelope(plain as never, { accreditations: true })).toBeNull()
    expect(renderEnvelope(plain as never, { accreditations: { includeDepositChanges: true } })).toMatchObject({
      accreditations: true,
    })
  })

  test('an exclusion above a deleted entry sets accreditations on the pair that owns it', async () => {
    await world()
    const acc = (id: number, vsId: number, validator: number | null, over: Record<string, unknown> = {}) => ({
      entry_id: String(id),
      id: String(id),
      schema_id: '1',
      role: 'ISSUER',
      vs_id: String(vsId),
      created: '1',
      effective_from: timeOf(1),
      validation_fees: '0',
      issuance_fees: '0',
      verification_fees: '0',
      validator_accreditation_id: validator === null ? null : String(validator),
      onboarding_state: 'VALIDATED',
      onboarding_last_state_change: '1',
      onboarding_fees: '0',
      onboarding_deposit: '0',
      onboarding_funding_account: '',
      onboarding_summary_digest: '',
      issuance_fee_discount: '0',
      verification_fee_discount: '0',
      modified: '1',
      ...over,
    })
    await t.db('credential_schema_v').insert(version(schema(1, 4), 1, null))
    await t
      .db('accreditation_v')
      .insert([
        version(acc(5, 1, null), 1, null),
        version(
          acc(6, 2, 5, { deleted: true, deleted_at: timeOf(5), deleted_height: '5', end_reason: 'EXPIRED' }),
          1,
          null
        ),
      ])
    await t.db('accreditation_ancestors').insert({ entry_id: '6', ancestor_id: '5', depth: 1 })
    const part = (excluded: boolean, from: number, to: number | null) =>
      version(
        {
          entry_id: '7',
          vs_id: '1',
          schema_id: '1',
          role: 'ISSUER',
          tu: '1',
          fiat_cost: '1',
          unrepaid_slash: '0',
          unrepaid_fiat: '0',
          slash_count: 0,
          excluded,
          accreditation_ids: ['5'],
        },
        from,
        to
      )
    await t.db('participation_trust_deposit_v').insert([part(false, 1, 10), part(true, 10, null)])
    await event(10, 'ac', 'set_participation_exclusion', { vs_id: '1', schema_id: '1', role: 'ISSUER' }, { vsIds: [1] })
    const out = await record()
    const a = out.pairs.find((p) => p.vsId === '2' && p.did === 'did:web:a.test')
    expect(Object.keys(a?.bits ?? {})).toContain('accreditations')
    expect(a?.triggers.map((x) => x.kind)).toEqual(['EVENT'])
  })

  test('a DID that matches no entry at the block keeps the pair of the last entry that held it', async () => {
    await world()
    // entry 2 rotates a.test away at block 10 with no window
    await t.db('verifiable_service_v').where({ entry_id: '2' }).whereNull('valid_to').update({ vid: 'did:web:a2.test' })
    await t
      .db('vid_history')
      .where({ vs_id: '2' })
      .update({
        replaced_at: timeOf(10),
        replaced_height: '10',
        transition_until: timeOf(10),
      })
    await t
      .db('vid_history')
      .insert({ vs_id: '2', vid: 'did:web:a2.test', acquired_at: timeOf(10), acquired_height: '10' })
    await event(10, 'vs', 'rotate_verifiable_identifier', {
      vs_id: '2',
      vid: 'did:web:a2.test',
      former: 'did:web:a.test',
    })
    const out = await record()
    // a.test matches no entry at the block: it keeps the pair of entry 2
    const former = out.pairs.find((p) => p.did === 'did:web:a.test')
    expect(former?.vsId).toBe('2')
    expect(Object.keys(former?.bits ?? {})).toContain('identifiers')
  })

  describe('the pair of a DID that matches no entry, kept by the entry that held it last', () => {
    // entry 3 rotated b.test out at block 6 and the window closed with it
    async function rotatedOut() {
      await t.db('verifiable_service_v').where({ entry_id: '3' }).update({ vid: 'did:web:b2.test' })
      await t
        .db('vid_history')
        .where({ vs_id: '3' })
        .update({ replaced_at: timeOf(6), replaced_height: '6', transition_until: timeOf(6) })
      await t
        .db('vid_history')
        .insert({ vs_id: '3', vid: 'did:web:b2.test', acquired_at: timeOf(6), acquired_height: '6' })
    }

    const pairOf = <P extends { did: string; vsId: string }>(list: P[], did: string, vsId: string) =>
      list.find((p) => p.did === did && p.vsId === vsId)

    const accreditation = (over: Record<string, unknown> = {}) => ({
      entry_id: '5',
      id: '5',
      schema_id: '1',
      role: 'ISSUER',
      vs_id: '3',
      created: '10',
      effective_from: timeOf(10),
      validation_fees: '0',
      issuance_fees: '0',
      verification_fees: '0',
      onboarding_state: 'VALIDATED',
      onboarding_last_state_change: '10',
      onboarding_fees: '0',
      onboarding_deposit: '0',
      onboarding_funding_account: '',
      onboarding_summary_digest: '',
      issuance_fee_discount: '0',
      verification_fee_discount: '0',
      modified: '10',
      ...over,
    })

    async function accreditationOfEntry3() {
      await t.db('credential_schema_v').insert(version(schema(1, 4), 1, null))
      await t.db('accreditation_v').insert(version(accreditation(), 10, null))
      await event(10, 'ac', 'validate_onboarding', { accreditation_id: '5' })
    }

    test('an Accreditation entry of the entry created: accreditations on its pair', async () => {
      await world()
      await rotatedOut()
      await accreditationOfEntry3()
      const out = await record()
      expect(pairOf(out.pairs, 'did:web:b.test', '3')?.bits.accreditations).toBe(true)
      expect(pairOf(out.pairs, 'did:web:b2.test', '3')?.bits.accreditations).toBe(true)
    })

    test('the same Accreditation entry when another entry holds the DID: no envelope for the entry that lost it', async () => {
      await world()
      await rotatedOut()
      await t.db('verifiable_service_v').insert(version(service(4, 2, 'did:web:b.test'), 8, null))
      await t
        .db('vid_history')
        .insert({ vs_id: '4', vid: 'did:web:b.test', acquired_at: timeOf(8), acquired_height: '8' })
      await accreditationOfEntry3()
      const out = await record()
      expect(pairOf(out.pairs, 'did:web:b.test', '3')).toBeUndefined()
      expect(pairOf(out.pairs, 'did:web:b2.test', '3')?.bits.accreditations).toBe(true)
    })

    test('the owner corporation changes: corporation on its pair, as List Changes and Subscribe Changes read it', async () => {
      await world()
      await rotatedOut()
      await event(10, 'co', 'update_corporation', { corporation_id: '2' }, { corporationIds: [2] })
      const out = await record()
      expect(pairOf(out.pairs, 'did:web:b.test', '3')?.bits.corporation).toBe(true)
      await t.db.raw('UPDATE indexer_state SET processed_height = 10 WHERE id = 1')
      const pairs = await readBlockPairs(t.db, 10)
      expect(renderEnvelope(pairOf(pairs, 'did:web:b.test', '3') as never, { corporation: true })).toMatchObject({
        corporation: true,
      })
      const page = (await listChanges(
        sqlPorts(t.db),
        { fromBlock: 10, dids: ['did:web:b.test'], channels: ['corporation'] as never, limit: 100 },
        10
      )) as { blocks: { changes: { did: string; vsId: string; corporation: boolean }[] }[] }
      expect(page.blocks.flatMap((b) => b.changes)).toMatchObject([
        { did: 'did:web:b.test', vsId: '3', corporation: true },
      ])
    })

    // entry 4 of another corporation takes b.test at block `taken`; the pair of entry 3 ends at block 10
    test.each([
      { how: 'taken by another entry at the block', until: 6, taken: 10 },
      { how: 'held by another entry when its window ends at the block', until: 10, taken: 8 },
    ])('a DID $how: its last envelope carries the changes of its entry and corporation', async (c) => {
      await world()
      await rotatedOut()
      await t
        .db('vid_history')
        .where({ vs_id: '3', vid: 'did:web:b.test' })
        .update({ transition_until: timeOf(c.until) })
      await t.db('verifiable_service_v').insert(version(service(4, 1, 'did:web:b.test'), c.taken, null))
      await t
        .db('vid_history')
        .insert({ vs_id: '4', vid: 'did:web:b.test', acquired_at: timeOf(c.taken), acquired_height: String(c.taken) })
      if (c.taken === 10) await event(10, 'vs', 'register_verifiable_service', { vs_id: '4', vid: 'did:web:b.test' })
      await accreditationOfEntry3()
      await event(10, 'co', 'set_sponsor', { corporation_id: '2' }, { corporationIds: [2] })
      await record()
      await t.db.raw('UPDATE indexer_state SET processed_height = 10 WHERE id = 1')
      const pairs = await readBlockPairs(t.db, 10)
      expect(pairOf(pairs, 'did:web:b.test', '3')?.bits).toMatchObject({ accreditations: true, corporation: true })
      expect(pairOf(pairs, 'did:web:b2.test', '3')?.bits).toMatchObject({ accreditations: true, corporation: true })
      expect(pairOf(pairs, 'did:web:b.test', '4')?.bits.corporation).toBeUndefined()
    })

    // ecosystem 4 moved from entry 3 to entry 1 at block 5, its window open until block 60, and is archived at block 10
    async function archivedAfterMove(former: number) {
      await t
        .db('ecosystem_v')
        .insert([
          version(ecosystem({ entry_id: '4', id: '4', vs_id: String(former) }), 1, 5),
          version(ecosystem({ entry_id: '4', id: '4', vs_id: '1' }), 5, 10),
          version(ecosystem({ entry_id: '4', id: '4', vs_id: '1', archived: true }), 10, null),
        ])
      await t.db('ecosystem_vs_history').insert([
        {
          ecosystem_id: '4',
          vs_id: String(former),
          from_at: timeOf(1),
          from_height: '1',
          until_at: timeOf(5),
          until_height: '5',
          transition_until: timeOf(60),
        },
        { ecosystem_id: '4', vs_id: '1', from_at: timeOf(5), from_height: '5' },
      ])
      await event(10, 'ec', 'archive_ecosystem', { ecosystem_id: '4' })
    }

    test('an ecosystem it identifies as the former entry of a move is archived: ecosystems on its pair', async () => {
      await world()
      await rotatedOut()
      await archivedAfterMove(3)
      const out = await record()
      expect(pairOf(out.pairs, 'did:web:b.test', '3')?.bits.ecosystems).toBe(true)
      expect(pairOf(out.pairs, 'did:web:eco.test', '1')?.bits.ecosystems).toBe(true)
      expect(pairOf(out.pairs, 'did:web:b2.test', '3')).toBeUndefined()
    })

    test('the same when the DID is still the current identifier of its entry', async () => {
      await world()
      await archivedAfterMove(2)
      const out = await record()
      expect(pairOf(out.pairs, 'did:web:a.test', '2')?.bits.ecosystems).toBe(true)
    })

    test('an ecosystem of the entry it last held, which it never identified, sets nothing on its pair', async () => {
      await world()
      await rotatedOut()
      await t
        .db('ecosystem_v')
        .insert([
          version(ecosystem({ vs_id: '3' }), 1, 10),
          version(ecosystem({ vs_id: '3', archived: true }), 10, null),
        ])
      await t.db('ecosystem_vs_history').insert({ ecosystem_id: '4', vs_id: '3', from_at: timeOf(1), from_height: '1' })
      await event(10, 'ec', 'archive_ecosystem', { ecosystem_id: '4' })
      const out = await record()
      expect(pairOf(out.pairs, 'did:web:b2.test', '3')?.bits.ecosystems).toBe(true)
      expect(pairOf(out.pairs, 'did:web:b.test', '3')).toBeUndefined()
    })
  })
})
