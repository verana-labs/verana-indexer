import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { listChanges } from '../../../src/api/verifiable-trust/changes'
import { listIndexedDids } from '../../../src/api/verifiable-trust/dids'
import { listPresented } from '../../../src/api/verifiable-trust/presented'
import { select } from '../../../src/api/verifiable-trust/selection'
import { sqlPorts } from '../../../src/api/verifiable-trust/sql_ports'
import { ensureBlockPartitions } from '../../../src/core/store/partitions'
import { recordEnvelopes } from '../../../src/resolver/stream'
import { openTestDb } from '../core/harness'

// The stream and list reads over the versioned tables: selection, List Indexed DIDs, List Changes, List Presented

let t: Awaited<ReturnType<typeof openTestDb>>

const SEC = 1_000_000_000
const timeOf = (h: number): string => String(1_700_000_000 * SEC + h * 6 * SEC)
const ACCOUNT = 'verana1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq'

beforeEach(async () => {
  t = await openTestDb()
  await t.db.raw(
    "UPDATE indexer_state SET vpr_id = 'vna-test', processed_height = 10, chain_applied_height = 10, processed_time_ns = ? WHERE id = 1",
    [timeOf(10)]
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

const version = (row: Record<string, unknown>, from: number, to: number | null) => ({
  ...row,
  valid_from: String(from),
  valid_to: to === null ? null : String(to),
})

const corporation = (id: number, vsId: number) => ({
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
})

const service = (id: number, corporationId: number, vid: string, account = '') => ({
  entry_id: String(id),
  id: String(id),
  corporation_id: String(corporationId),
  vid,
  vs_account: account,
  msg_types: [],
  spend_limit: '[]',
  fee_spend_limit: '[]',
  created: '1',
  modified: '1',
})

const accreditation = (id: number, vsId: number, validator: number | null, over: Record<string, unknown> = {}) => ({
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

// Entries: 1 (corporation 1), 2 and 3 (corporation 2, entry 3 holds a rotated identifier), 4 (corporation 3, validated
// by entry 2)
async function world() {
  await t
    .db('corporation_v')
    .insert([1, 2, 3].map((c) => version(corporation(c, c === 1 ? 1 : c === 2 ? 2 : 4), 1, null)))
  await t
    .db('verifiable_service_v')
    .insert([
      version(service(1, 1, 'did:web:eco.test'), 1, null),
      version(service(2, 2, 'did:web:a.test', ACCOUNT), 1, null),
      version(service(3, 2, 'did:web:b2.test'), 1, null),
      version(service(4, 3, 'did:web:c.test'), 1, null),
    ])
  await t.db('vid_history').insert([
    { vs_id: '1', vid: 'did:web:eco.test', acquired_at: '1', acquired_height: '1' },
    { vs_id: '2', vid: 'did:web:a.test', acquired_at: '1', acquired_height: '1' },
    {
      vs_id: '3',
      vid: 'did:web:b.test',
      acquired_at: '1',
      acquired_height: '1',
      replaced_at: timeOf(5),
      replaced_height: '5',
      transition_until: timeOf(50),
    },
    { vs_id: '3', vid: 'did:web:b2.test', acquired_at: timeOf(5), acquired_height: '5' },
    { vs_id: '4', vid: 'did:web:c.test', acquired_at: '1', acquired_height: '1' },
  ])
  await t
    .db('accreditation_v')
    .insert([version(accreditation(10, 2, null), 1, null), version(accreditation(11, 4, 10), 1, null)])
}

const key = (p: { did: string; vsId: string }) => `${p.vsId}|${p.did}`

describe('over the database', () => {
  test('List Indexed DIDs: every identifier, the former one in its window, the stable order', async () => {
    await world()
    const out = await listIndexedDids(sqlPorts(t.db), {}, 10)
    expect(out.atBlock).toBe('10')
    expect((out.dids as { did: string; match: string }[]).map((d) => `${d.did}|${d.match}`)).toEqual([
      'did:web:eco.test|CURRENT',
      'did:web:a.test|CURRENT',
      'did:web:b2.test|CURRENT',
      'did:web:b.test|FORMER',
      'did:web:c.test|CURRENT',
    ])
  })

  test('selection: dids bring one hop, vsAccounts and corporationId read the tables, the account an upper-case account', async () => {
    await world()
    const view = await sqlPorts(t.db).viewAt(10)
    const pairs = async (s: Parameters<typeof select>[2]) => (await select(null, view, s)).pairs().map(key)
    expect(await pairs({ dids: ['did:web:a.test'] })).toEqual(['2|did:web:a.test', '4|did:web:c.test'])
    expect(await pairs({ vsAccounts: [ACCOUNT.toUpperCase()] })).toEqual(['2|did:web:a.test', '4|did:web:c.test'])
    expect(await pairs({ corporationId: '2' })).toEqual([
      '2|did:web:a.test',
      '3|did:web:b.test',
      '3|did:web:b2.test',
      '4|did:web:c.test',
    ])
    expect(await pairs({ dids: ['did:web:a.test'], corporationId: '3' })).toEqual(['4|did:web:c.test'])
    expect(await pairs({ dids: [] })).toEqual([])
  })

  test('List Changes reads the stored envelopes of the blocks and pages through them', async () => {
    await world()
    await t.db('activity_items').insert({
      id: '1',
      height: '10',
      time_ns: timeOf(10),
      origin: 'TX',
      tx_hash: 'A'.repeat(64),
      msg_index: 0,
      event_module: 'vs',
      event_type: 'update_verifiable_service',
      attributes: JSON.stringify({ vs_id: '2' }),
      entity_type: 'VERIFIABLE_SERVICE',
      entity_key: '2',
      vs_ids: '{2}',
      corporation_ids: '{}',
    })
    await t.db('verifiable_service_v').where({ entry_id: '2' }).update({ valid_to: '10' })
    await t
      .db('verifiable_service_v')
      .insert(version({ ...service(2, 2, 'did:web:a.test', ACCOUNT), msg_types: ['X'] }, 10, null))
    const trx = await t.db.transaction()
    await recordEnvelopes(trx, 10, [])
    await trx.commit()
    const ports = sqlPorts(t.db)
    expect(await ports.heightsWithEnvelopes(1, 10, 10)).toEqual([10])
    expect(await ports.heightsWithEnvelopes(1, 10, 10, ['service', 'trust'])).toEqual([10])
    expect(await ports.heightsWithEnvelopes(1, 10, 10, ['trust', 'credentials'])).toEqual([])
    const out = (await listChanges(ports, { fromBlock: 1, dids: ['did:web:a.test'], channels: ['service'] }, 10)) as {
      blocks: { block: string; ecsWhitelistFromHeight: string; changes: { did: string; service: unknown }[] }[]
      nextFromBlock: string | null
    }
    expect(out.nextFromBlock).toBeNull()
    expect(out.blocks.map((b) => b.block)).toEqual(['10'])
    // no WL-ECS version yet: the initial height of the segment (L6930)
    expect(out.blocks[0].ecsWhitelistFromHeight).toBe('1')
    await t.db('ecs_whitelist_version').insert({ from_height: '9', ecosystem_ids: [], entries: '[]' })
    const versioned = (await listChanges(
      ports,
      { fromBlock: 1, dids: ['did:web:a.test'], channels: ['service'] },
      10
    )) as {
      blocks: { ecsWhitelistFromHeight: string }[]
    }
    expect(versioned.blocks.map((b) => b.ecsWhitelistFromHeight)).toEqual(['9'])
    expect(out.blocks[0].changes[0]).toMatchObject({ did: 'did:web:a.test', vsId: '2', service: { msgTypes: ['X'] } })
    const none = (await listChanges(ports, { fromBlock: 1, dids: ['did:web:c.test'], channels: ['service'] }, 10)) as {
      blocks: unknown[]
    }
    expect(none.blocks).toEqual([])
  })

  test('List Presented Credentials lists nothing without a persisted evaluation; an unknown schema is 404', async () => {
    await world()
    const ports = sqlPorts(t.db)
    await expect(listPresented(ports, { schemaIds: ['1'] }, 10)).rejects.toMatchObject({ status: 404 })
    const out = await listPresented(ports, { jsonSchemaDigestSri: 'sha384-none' }, 10)
    expect(out).toEqual({ atBlock: '10', items: [], nextCursor: null })
  })
})
