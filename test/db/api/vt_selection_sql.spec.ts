import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { BlockData, listChanges, subscribedOf } from '../../../src/api/verifiable-trust/changes'
import { listIndexedDids } from '../../../src/api/verifiable-trust/dids'
import { listPresented } from '../../../src/api/verifiable-trust/presented'
import { sqlPorts } from '../../../src/api/verifiable-trust/sql_ports'
import type { Selector } from '../../../src/api/verifiable-trust/types'
import { ensureBlockPartitions } from '../../../src/core/store/partitions'
import { openTestDb } from '../core/harness'

// The selection, List Changes, List Indexed DIDs and List Presented Credentials over the database agree with the
// evaluator that reads the same state block by block

let t: Awaited<ReturnType<typeof openTestDb>>

const SEC = 1_000_000_000
const timeOf = (h: number): string => String(1_700_000_000 * SEC + h * 6 * SEC)
const ACCOUNT = 'verana1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq'
const LAST = 14
const A = 'did:web:a.test'
const B = 'did:web:b.test'
const B2 = 'did:web:b2.test'
const C = 'did:web:c.test'
const ECO = 'did:web:eco.test'

const version = (row: Record<string, unknown>, from: number, to: number | null) => ({
  ...row,
  valid_from: String(from),
  valid_to: to === null ? null : String(to),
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

const accreditation = (id: number, vsId: number, validator: number | null) => ({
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
})

const schema = (id: number) => ({
  entry_id: String(id),
  id: String(id),
  ecosystem_id: '1',
  created: '1',
  archived: false,
  issuer_grantor_accreditation_validity_period: 0,
  verifier_grantor_accreditation_validity_period: 0,
  issuer_accreditation_validity_period: 0,
  verifier_accreditation_validity_period: 0,
  holder_accreditation_validity_period: 0,
  issuer_onboarding_mode: 'ISSUER_ONBOARDING_MODE_OPEN',
  verifier_onboarding_mode: 'VERIFIER_ONBOARDING_MODE_OPEN',
  verifier_credential_schema_ids: '{}',
  holder_onboarding_mode: 'HOLDER_ONBOARDING_MODE_NO_ONBOARDING_PROCESS',
  subject_kind: 'SERVICE',
  presentation_mode: 'PRESENTATION_MODE_PUBLIC',
  credential_format: 'CREDENTIAL_FORMAT_W3C_JSONLD',
  credential_anchoring: 'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST',
  presentation_validity_period: '0',
  pricing_asset_type: 'COIN',
  pricing_asset: 'uvna',
  digest_algorithm: 'sha384',
  root_accreditation_ids: '{}',
  json_schema_id: 'js',
  title: 't',
  description: 'd',
  json_schema_digest_sri: 'sha384-s1',
  modified: '1',
})

const bit = (...names: string[]): string => JSON.stringify(Object.fromEntries(names.map((n) => [n, true])))

// Entries: 1 (corporation 1), 2 and 3 (corporation 2; entry 3 rotates B to B2 at block 5, B stays a former identifier
// until block 50), 4 (corporation 3, validated by entry 2). A presents a credential of schema 1 itself from block 3.
// Entry 2 changes its vs_account at block 8, so that block 7 is the last one where the account selects it at B-1.
async function world(): Promise<void> {
  const { db } = t
  await db.raw(
    "UPDATE indexer_state SET vpr_id = 'vna-test', processed_height = ?, chain_applied_height = ?, processed_time_ns = ? WHERE id = 1",
    [LAST, LAST, timeOf(LAST)]
  )
  await db('segments').insert({ seq: 1, chain_id: 'c', kind: 'FIRST', initial_height: '1', genesis_time_ns: '1' })
  const trx = await db.transaction()
  await ensureBlockPartitions(trx, LAST, 1_000_000)
  for (let h = 1; h <= LAST; h++) {
    await trx('blocks').insert({ height: String(h), time_ns: timeOf(h), hash: `h${h}`, tx_count: 0, segment: 1 })
  }
  await trx.commit()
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
  await db('corporation_v').insert(
    [1, 2, 3].map((c) => version(corporation(c, c === 1 ? 1 : c === 2 ? 2 : 4), 1, null))
  )
  await db('verifiable_service_v').insert([
    version(service(1, 1, ECO), 1, null),
    version(service(2, 2, A, ACCOUNT), 1, 8),
    version(service(2, 2, A, ''), 8, null),
    version(service(3, 2, B), 1, 5),
    version(service(3, 2, B2), 5, null),
    version(service(4, 3, C), 1, null),
  ])
  await db('vid_history').insert([
    { vs_id: '1', vid: ECO, acquired_at: '1', acquired_height: '1' },
    { vs_id: '2', vid: A, acquired_at: '1', acquired_height: '1' },
    {
      vs_id: '3',
      vid: B,
      acquired_at: '1',
      acquired_height: '1',
      replaced_at: timeOf(5),
      replaced_height: '5',
      transition_until: timeOf(11),
    },
    { vs_id: '3', vid: B2, acquired_at: timeOf(5), acquired_height: '5' },
    { vs_id: '4', vid: C, acquired_at: '1', acquired_height: '1' },
  ])
  await db('accreditation_v').insert([
    version(accreditation(10, 2, null), 1, null),
    version(accreditation(11, 4, 10), 3, 9),
    version(accreditation(12, 1, 10), 9, null),
  ])
  await db('credential_schema_v').insert([version(schema(1), 1, null)])
  const doc = (from: number, to: number | null) => ({
    did: A,
    valid_from: String(from),
    valid_to: to === null ? null : String(to),
    did_document_fetched_height: String(from),
    services: '[]',
  })
  await db('did_evaluation_v').insert([doc(3, null), { ...doc(1, 3), did_document_fetched_height: null }])
  await db('did_linked_vp').insert({
    did: A,
    eval_from: '3',
    ord: 0,
    service_id: `${A}#vpr-schemas-service-vtc-vp`,
    endpoint: 'https://a.test/vp.json',
    fetched: true,
    signature_valid: true,
  })
  await db('did_credential').insert({
    did: A,
    eval_from: '3',
    ord: 0,
    identity_sha256: 'k1',
    format: 'W3C_VTC',
    issuer_did: A,
    subject_id: A,
    vtjsc_url: 'https://eco.test/jsc.json',
    vtjsc_schema_id: '1',
    linked_vp_ords: '{0}',
    proof_valid: true,
  })
  await db('resolver_presented_vtjsc').insert({
    url: 'https://eco.test/jsc.json',
    schema_id: '1',
    did: A,
    eval_from: '3',
  })
  await db('vtjsc_record_v').insert([
    {
      url: 'https://eco.test/jsc.json',
      valid_from: '3',
      valid_to: '12',
      resolves: true,
      vpr_ref: 'vpr:verana:vna-test:cs:1',
      vpr_schema_id: '1',
      digest_sri: 'sha384-s1',
    },
    {
      url: 'https://eco.test/jsc.json',
      valid_from: '12',
      resolves: true,
      vpr_ref: 'vpr:verana:vna-test:cs:1',
      vpr_schema_id: '1',
      digest_sri: 'sha384-changed',
    },
  ])
  // stored envelopes: pair rows and corporation-wide rows
  const row = (height: number, vsId: number, did: string, ...channels: string[]) => ({
    height: String(height),
    vs_id: String(vsId),
    did,
    channels: bit(...channels),
  })
  await db('resolver_envelope').insert([
    row(2, 2, A, 'trust'),
    row(3, 2, A, 'trust', 'credentials'),
    row(4, 3, B, 'identifiers'),
    row(5, 3, B, 'identifiers'),
    row(5, 3, B2, 'identifiers', 'trust'),
    row(6, 4, C, 'trust'),
    row(7, 1, ECO, 'trust'),
    row(8, 2, A, 'service'),
    row(9, 4, C, 'trust'),
    row(10, 2, A, 'trust'),
    row(12, 3, B, 'trust'),
    row(13, 3, B2, 'trust'),
    row(13, 4, C, 'statistics'),
    row(14, 2, A, 'trust'),
  ])
  await db('resolver_envelope_corp').insert([
    { height: '6', corporation_id: '2', channel: 'corporation' },
    { height: '11', corporation_id: '2', channel: 'corporation' },
    { height: '11', corporation_id: '3', channel: 'corporationDeposit' },
  ])
}

beforeEach(async () => {
  t = await openTestDb()
  await world()
})
afterEach(async () => {
  await t.close()
})

const SELECTORS: [string, Selector][] = [
  ['every DID', {}],
  ['dids: A with its hop', { dids: [A] }],
  ['dids: a former identifier', { dids: [B] }],
  ['dids: two', { dids: [B2, C] }],
  ['dids: none given', { dids: [] }],
  ['dids: unknown', { dids: ['did:web:zz.test'] }],
  ['vsAccounts', { vsAccounts: [ACCOUNT] }],
  ['vsAccounts in upper case', { vsAccounts: [ACCOUNT.toUpperCase()] }],
  ['vsAccounts and dids', { vsAccounts: [ACCOUNT], dids: [C] }],
  ['corporationId', { corporationId: '2' }],
  ['corporationId alone with a hop', { corporationId: '3' }],
  ['dids and corporationId', { dids: [A], corporationId: '3' }],
  ['dids, vsAccounts and corporationId', { dids: [B], vsAccounts: [ACCOUNT], corporationId: '2' }],
  ['schemaIds', { schemaIds: ['1'] }],
  ['schemaIds none', { schemaIds: [] }],
  ['schemaIds with dids', { schemaIds: ['1'], dids: [C] }],
  ['schemaIds with corporationId', { schemaIds: ['1'], corporationId: '1' }],
  ['includeIssuers with dids', { dids: [A], includeIssuers: true }],
  ['includeIssuers with a corporation', { corporationId: '2', includeIssuers: true }],
  ['includeIssuers with schemaIds', { schemaIds: ['1'], includeIssuers: true }],
  ['includeIssuers with none given', { dids: [], includeIssuers: true }],
]

const EMPTY = new Set(['dids: none given', 'dids: unknown', 'schemaIds none', 'includeIssuers with none given'])

const CHANNEL_SETS = [
  ['trust'],
  ['trust', 'identifiers', 'credentials', 'service', 'statistics'],
  ['corporation', 'accreditations'],
]

const DEPOSIT: ('corporation' | 'accreditations')[] = ['corporation', 'accreditations']

async function viaEvaluator(selector: Selector, channelNames: string[], includeDeposit: boolean) {
  const ports = sqlPorts(t.db)
  const channels = subscribedOf(channelNames as never, includeDeposit ? DEPOSIT : [])
  const out: { block: string; changes: unknown[] }[] = []
  for (let h = 1; h <= LAST; h++) {
    const changes = await new BlockData(ports, h).changes(selector, channels)
    if (changes.length > 0) out.push({ block: String(h), changes })
  }
  return out
}

describe('List Changes from the database', () => {
  for (const [name, selector] of SELECTORS) {
    test(`${name}: the blocks and envelopes are those of the evaluator`, async () => {
      for (const channels of CHANNEL_SETS) {
        for (const includeDeposit of [false, true]) {
          const want = await viaEvaluator(selector, channels, includeDeposit)
          if (channels.length === 5 && includeDeposit) expect(want.length > 0).toBe(!EMPTY.has(name))
          const got = (await listChanges(
            sqlPorts(t.db),
            {
              fromBlock: 1,
              ...selector,
              channels: channels as never,
              includeDepositChanges: includeDeposit ? DEPOSIT : [],
              limit: 1000,
            },
            LAST
          )) as { blocks: { block: string; changes: unknown[] }[]; nextFromBlock: string | null }
          expect({
            channels,
            includeDeposit,
            blocks: got.blocks.map((b) => ({ block: b.block, changes: b.changes })),
          }).toEqual({
            channels,
            includeDeposit,
            blocks: want,
          })
          expect(got.nextFromBlock).toBeNull()
        }
      }
    })
  }

  test('a DID that matches no entry keeps the pair of its last entry for dids, and no selector by entry reaches it', async () => {
    // B was replaced at block 5 and its window closed at block 11: at block 12 it matches no entry
    const pairs = async (selector: Selector): Promise<string[]> => {
      const page = (await listChanges(
        sqlPorts(t.db),
        { fromBlock: 12, ...selector, channels: ['trust'] as never, limit: 100 },
        LAST
      )) as { blocks: { block: string; changes: { did: string; vsId: string }[] }[] }
      return page.blocks
        .filter((b) => b.block === '12')
        .flatMap((b) => b.changes.map((c) => `${b.block}|${c.vsId}|${c.did}`))
    }
    expect(await pairs({ dids: [B] })).toEqual([`12|3|${B}`])
    expect(await pairs({ corporationId: '2' })).toEqual([])
    expect(await pairs({ vsAccounts: [ACCOUNT] })).toEqual([])
  })

  // L5790: the last entry that held a DID is the one whose window ended last, a row closed with no window included
  test('the pair of a DID that matches no entry is the entry whose window ended last', async () => {
    const D = 'did:web:d.test'
    await t.db('vid_history').insert([
      {
        vs_id: '2',
        vid: D,
        acquired_at: '1',
        acquired_height: '1',
        replaced_at: timeOf(6),
        replaced_height: '6',
        transition_until: timeOf(9),
      },
      { vs_id: '4', vid: D, acquired_at: '1', acquired_height: '1', replaced_at: timeOf(7), replaced_height: '7' },
    ])
    await t.db('resolver_envelope').insert([
      { height: '12', vs_id: '2', did: D, channels: bit('trust') },
      { height: '12', vs_id: '4', did: D, channels: bit('trust') },
    ])
    const page = (await listChanges(
      sqlPorts(t.db),
      { fromBlock: 12, dids: [D], channels: ['trust'] as never, limit: 100 },
      LAST
    )) as { blocks: { block: string; changes: { did: string; vsId: string }[] }[] }
    expect(page.blocks.flatMap((b) => b.changes.map((c) => `${b.block}|${c.vsId}|${c.did}`))).toEqual([`12|2|${D}`])
  })

  test('a page ends at the next block that holds a change, and the next page starts there', async () => {
    const ports = sqlPorts(t.db)
    const all = (await listChanges(ports, { fromBlock: 1, channels: ['trust'] as never, limit: 1000 }, LAST)) as {
      blocks: { block: string }[]
    }
    const seen: string[] = []
    let from = 1
    for (let guard = 0; guard < 20; guard++) {
      const page = (await listChanges(ports, { fromBlock: from, channels: ['trust'] as never, limit: 2 }, LAST)) as {
        blocks: { block: string }[]
        nextFromBlock: string | null
      }
      seen.push(...page.blocks.map((b) => b.block))
      expect(page.blocks.length).toBeLessThanOrEqual(2)
      if (page.nextFromBlock === null) break
      expect(all.blocks.map((b) => b.block)).toContain(page.nextFromBlock)
      from = Number(page.nextFromBlock)
    }
    expect(seen).toEqual(all.blocks.map((b) => b.block))
  })

  test('a page runs as many statements for 5 blocks as for 500, each block with the first one of its list version', async () => {
    await t.db.raw(
      `INSERT INTO resolver_envelope (height, vs_id, did, channels)
       SELECT g, 4, ?, '{"trust": true}'::jsonb FROM generate_series(100, 599) g`,
      [C]
    )
    await t.db.raw(
      `INSERT INTO blocks (height, time_ns, hash, tx_count, segment)
       SELECT g, 1700000000000000000 + g * 6000000000, 'g' || g, 0, 1 FROM generate_series(100, 599) g`
    )
    await t.db('ecs_whitelist_version').insert([
      { from_height: '101', ecosystem_ids: ['1'], entries: '[]' },
      { from_height: '103', ecosystem_ids: ['2'], entries: '[]' },
    ])
    const counts: number[] = []
    for (const limit of [5, 500]) {
      let statements = 0
      const count = () => void statements++
      t.db.on('query', count)
      const page = (await listChanges(
        sqlPorts(t.db),
        { fromBlock: 100, channels: ['trust'] as never, limit },
        599
      )) as { blocks: { block: string; ecsWhitelistFromHeight: string }[] }
      t.db.removeListener('query', count)
      counts.push(statements)
      expect(page.blocks).toHaveLength(limit)
      expect(page.blocks.slice(0, 5).map((b) => b.ecsWhitelistFromHeight)).toEqual(['1', '101', '101', '103', '103'])
    }
    expect(counts[1]).toBe(counts[0])
  })

  test('a selective catch-up over 10,000 blocks of other DIDs is answered in under a second', async () => {
    await t.db.raw(
      `INSERT INTO resolver_envelope (height, vs_id, did, channels)
       SELECT g, 4, ?, '{"trust": true}'::jsonb FROM generate_series(100, 10099) g`,
      [C]
    )
    await t.db.raw(
      `INSERT INTO blocks (height, time_ns, hash, tx_count, segment)
       SELECT g, 1700000000000000000 + g * 6000000000, 'g' || g, 0, 1 FROM generate_series(100, 10099) g`
    )
    await t.db.raw(
      'UPDATE indexer_state SET processed_height = 10099, chain_applied_height = 10099, processed_time_ns = 1700000000000000000 + 10099 * 6000000000 WHERE id = 1'
    )
    const started = Date.now()
    const page = (await listChanges(
      sqlPorts(t.db),
      { fromBlock: 14, dids: [A], channels: ['trust'] as never, limit: 100 },
      10099
    )) as { blocks: { block: string }[]; nextFromBlock: string | null }
    expect(Date.now() - started).toBeLessThan(1000)
    expect(page.blocks.map((b) => b.block)).toEqual(['14'])
    expect(page.nextFromBlock).toBeNull()
  })

  test('includeIssuers over 10,000 blocks of other DIDs is answered in under a second, with issuer rows in place', async () => {
    await t.db.raw(
      `INSERT INTO resolver_envelope (height, vs_id, did, channels)
       SELECT g, 4, ?, '{"trust": true}'::jsonb FROM generate_series(100, 10099) g`,
      [C]
    )
    await t.db.raw(
      `INSERT INTO blocks (height, time_ns, hash, tx_count, segment)
       SELECT g, 1700000000000000000 + g * 6000000000, 'g' || g, 0, 1 FROM generate_series(100, 10099) g`
    )
    await t.db.raw(
      'UPDATE indexer_state SET processed_height = 10099, chain_applied_height = 10099, processed_time_ns = 1700000000000000000 + 10099 * 6000000000 WHERE id = 1'
    )
    await t.db('resolver_issuer_did').insert([
      { issuer_did: B, did: A, eval_from: '1' },
      { issuer_did: B2, did: B, eval_from: '1' },
    ])
    const ports = sqlPorts(t.db)
    for (const selector of [{ dids: [A] }, { corporationId: '2' }, { schemaIds: ['1'] }]) {
      const started = Date.now()
      const page = (await listChanges(
        ports,
        { fromBlock: 14, ...selector, includeIssuers: true, channels: ['trust'] as never, limit: 100 },
        10099
      )) as { blocks: { block: string }[]; nextFromBlock: string | null }
      expect(Date.now() - started).toBeLessThan(1000)
      expect(page.nextFromBlock).toBeNull()
      expect(page.blocks.every((b) => Number(b.block) < 100)).toBe(true)
    }
    const started = Date.now()
    const changes = await new BlockData(ports, 5000).changes(
      { dids: [A], includeIssuers: true },
      subscribedOf(['trust'])
    )
    expect(Date.now() - started).toBeLessThan(1000)
    expect(changes).toEqual([])
  })

  const changesAt = async (
    selector: Selector,
    block: number
  ): Promise<{ viaEvaluator: string[]; viaList: string[] }> => {
    const render = (changes: { did: string; vsId: string }[]): string[] =>
      changes.map((c) => `${c.vsId}|${c.did}`).sort()
    const evaluated = await new BlockData(sqlPorts(t.db), block).changes(selector, subscribedOf(['trust']))
    const page = (await listChanges(
      sqlPorts(t.db),
      { fromBlock: block, ...selector, channels: ['trust'] as never, limit: 1000 },
      LAST
    )) as { blocks: { block: string; changes: { did: string; vsId: string }[] }[] }
    return {
      viaEvaluator: render(evaluated as unknown as { did: string; vsId: string }[]),
      viaList: render(page.blocks.find((b) => b.block === String(block))?.changes ?? []),
    }
  }

  test('an entry that the one hop adds at the block before brings its pairs at the block too', async () => {
    const C2 = 'did:web:c2.test'
    await t.db('verifiable_service_v').where('entry_id', '4').delete()
    await t.db('verifiable_service_v').insert([version(service(4, 3, C), 1, 9), version(service(4, 3, C2), 9, null)])
    await t
      .db('vid_history')
      .where({ vs_id: '4', vid: C })
      .update({
        replaced_at: timeOf(9),
        replaced_height: '9',
        transition_until: timeOf(12),
      })
    await t.db('vid_history').insert({ vs_id: '4', vid: C2, acquired_at: timeOf(9), acquired_height: '9' })
    await t.db('resolver_envelope').insert({ height: '9', vs_id: '4', did: C2, channels: bit('trust') })
    // entry 4 is below entry 2 up to block 8 only
    expect(await changesAt({ dids: [A] }, 9)).toEqual({
      viaEvaluator: [`4|${C}`, `4|${C2}`],
      viaList: [`4|${C}`, `4|${C2}`],
    })
  })

  test('the window of a former identifier at the block before is read at the time of that block', async () => {
    await t
      .db('accreditation_v')
      .insert([version(accreditation(13, 3, null), 1, null), version(accreditation(14, 1, 13), 1, null)])
    await t.db('resolver_envelope').insert({ height: '11', vs_id: '1', did: ECO, channels: bit('trust') })
    // B is a former identifier of entry 3 up to the time of block 11 (exclusive): entry 1 is below it at block 10
    expect(await changesAt({ dids: [B] }, 11)).toEqual({
      viaEvaluator: [`1|${ECO}`],
      viaList: [`1|${ECO}`],
    })
  })

  test('the first block after a gap has no block before it: no error, accounts read at the block alone', async () => {
    await t.db('blocks').where('height', '7').delete()
    const page = (await listChanges(
      sqlPorts(t.db),
      { fromBlock: 8, vsAccounts: [ACCOUNT], channels: ['service'] as never },
      LAST
    )) as { blocks: { block: string }[] }
    expect(page.blocks).toEqual([])
    expect(
      await new BlockData(sqlPorts(t.db), 8).changes({ vsAccounts: [ACCOUNT] }, subscribedOf(['service']))
    ).toEqual([])
  })
})

describe('List Indexed DIDs from the database', () => {
  const FILTERS: Selector[] = [
    {},
    { dids: [A] },
    { vsAccounts: [ACCOUNT] },
    { corporationId: '2' },
    { dids: [B], corporationId: '2' },
  ]

  test('pages of one row cover the same rows as one page, at any block', async () => {
    const ports = sqlPorts(t.db)
    for (const height of [2, 6, 10, LAST]) {
      for (const selector of FILTERS) {
        for (const match of [undefined, 'CURRENT', 'FORMER'] as const) {
          const whole = (await listIndexedDids(ports, { ...selector, match, limit: 10_000 }, height)) as {
            dids: unknown[]
            nextCursor: string | null
          }
          expect(whole.nextCursor).toBeNull()
          const rows: unknown[] = []
          let cursor: string | undefined
          for (let guard = 0; guard < 50; guard++) {
            const page = (await listIndexedDids(ports, { ...selector, match, limit: 1, cursor }, height)) as {
              dids: unknown[]
              nextCursor: string | null
            }
            rows.push(...page.dids)
            if (page.nextCursor === null) break
            cursor = page.nextCursor
          }
          expect(rows).toEqual(whole.dids)
        }
      }
    }
  })

  test('the order is vsId, CURRENT before FORMER, acquired height descending, DID', async () => {
    const out = (await listIndexedDids(sqlPorts(t.db), {}, 10)) as { dids: { did: string; match: string }[] }
    expect(out.dids.map((d) => `${d.did}|${d.match}`)).toEqual([
      `${ECO}|CURRENT`,
      `${A}|CURRENT`,
      `${B2}|CURRENT`,
      `${B}|FORMER`,
      `${C}|CURRENT`,
    ])
  })

  test('a former identifier leaves the list when its window closes', async () => {
    const out = (await listIndexedDids(sqlPorts(t.db), { dids: [B] }, LAST)) as { dids: { did: string }[] }
    expect(out.dids.map((d) => d.did)).toEqual([])
  })
})

describe('List Presented Credentials from the index', () => {
  test('the DIDs that present a credential of a schema, by the record in force at the block', async () => {
    const ports = sqlPorts(t.db)
    const names = async (height: number) =>
      (
        (await listPresented(ports, { schemaIds: ['1'], credentialTrusted: false }, height)) as {
          items: { did: string }[]
        }
      ).items.map((i) => i.did)
    expect(await names(2)).toEqual([])
    expect(await names(3)).toEqual([A])
    expect(await names(11)).toEqual([A])
    expect(await names(12)).toEqual([])
  })

  test('a schema nobody presents is answered from the index', async () => {
    const view = await sqlPorts(t.db).viewAt(LAST)
    expect(await view.sel.presentingEntries(['2'])).toEqual([])
    expect(await (await sqlPorts(t.db).viewAt(10)).sel.presentingEntries(['1'])).toEqual([{ vsId: '2', did: A }])
    expect(await (await sqlPorts(t.db).viewAt(10)).sel.presentingEntries(['1'], '2')).toEqual([])
  })
})
