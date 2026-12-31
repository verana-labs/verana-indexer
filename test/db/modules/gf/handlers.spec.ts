import { toBech32 } from '@cosmjs/encoding'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { corporationOf, setPolicy } from '../../../../src/core/store/policy_map'
import type { ChainEvent, DecodedMsg, EntityDef, Fields, Handler, Trx } from '../../../../src/core/types'
import { CORPORATION } from '../../../../src/modules/co/entities'
import { ECOSYSTEM } from '../../../../src/modules/ec/entities'
import {
  GOVERNANCE_FRAMEWORK_DOCUMENT,
  GOVERNANCE_FRAMEWORK_VERSION,
  NETWORK_GOVERNANCE,
  NETWORK_KEY,
} from '../../../../src/modules/gf/entities'
import { acceptVersion, addDocument, increaseVersion } from '../../../../src/modules/gf/handlers'
import { VERIFIABLE_SERVICE } from '../../../../src/modules/vs/entities'
import { chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from '../../core/harness'

let t: TestDb

const SEC = 1000000000n
const T0 = 1764597200n * SEC
const timeAt = (height: number): bigint => T0 + BigInt(height) * SEC + 123456789n
const iso = (ns: bigint): string => new Date(Number(ns / 1000000n)).toISOString().replace('.000Z', 'Z')
const whole = (height: number): string => iso(timeAt(height) - (timeAt(height) % SEC))
const exact = (height: number): string =>
  `${iso(timeAt(height) - (timeAt(height) % SEC)).slice(0, -1)}.${String(timeAt(height) % SEC).padStart(9, '0')}Z`
const POLICY = toBech32('verana', new Uint8Array(20).fill(7))
const COUNCIL = toBech32('verana', new Uint8Array(20).fill(9))

beforeEach(async () => {
  t = await openTestDb({ corporationOf }, [])
  await t.db.transaction(async (trx) => {
    await setPolicy(trx, { policyAddress: POLICY, groupId: 3, corporationId: 4, height: 1 })
    await setPolicy(trx, { policyAddress: COUNCIL, groupId: 1, council: true, height: 1 })
    for (const [id, owner] of [
      [7, 4],
      [8, 4],
      [9, 5],
    ])
      await t.store.write(trx, VERIFIABLE_SERVICE, id, 1, {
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
    for (const [id, vs] of [
      [4, 7],
      [5, 9],
    ])
      await t.store.write(trx, CORPORATION, id, 1, {
        id,
        policy_address: toBech32('verana', new Uint8Array(20).fill(100 + id)),
        created: T0,
        language: 'en',
        vs_id: vs,
        active_version: 1,
        sponsor_corporation_id: null,
        accepted_ngf_version: 1,
        acceptance_deadline: null,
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
      creation_fee: null,
      modified: T0,
    })
    await t.store.write(trx, GOVERNANCE_FRAMEWORK_VERSION, 1, 1, version(1, {}, 1, { active_since: T0 }))
    await t.store.write(trx, GOVERNANCE_FRAMEWORK_VERSION, 10, 1, version(10, { corporation_id: 4 }, 1))
    await t.store.write(trx, GOVERNANCE_FRAMEWORK_VERSION, 11, 1, version(11, { ecosystem_id: 2 }, 1))
    await t.store.newEntry(trx, NETWORK_GOVERNANCE, NETWORK_KEY).then((entry) =>
      t.store.write(trx, NETWORK_GOVERNANCE, entry, 1, {
        network_governance_framework_versions: [1],
        ngf_acceptance_deadline: null,
      })
    )
  })
})
afterEach(async () => {
  await t.close()
})

const version = (id: number, owner: Fields, v: number, over: Fields = {}): Fields => ({
  id,
  ecosystem_id: null,
  corporation_id: null,
  created: T0,
  version: v,
  active_since: T0,
  acceptance_deadline: null,
  ...owner,
  ...over,
})

const msgOf = (type: string, value: Record<string, unknown>): DecodedMsg => ({
  typeUrl: `/verana.gf.v1.${type}`,
  value,
  inner: null,
})

async function run(
  handler: Handler,
  height: number,
  msg: DecodedMsg,
  event: ChainEvent,
  over: Parameters<typeof txBatch>[1] = { signer: POLICY }
) {
  await t.db.transaction(async (trx: Trx) => {
    const ctx = handlerCtx(t, trx, height, timeAt(height), txBatch(msg, { events: [event], ...over }), event)
    await handler(ctx)
    await t.items.flush(trx)
  })
}

const gf = (type: string, attrs: Record<string, string>): ChainEvent => chainEvent(type, attrs, { module: 'gf' })

const addMsg = (over: Record<string, unknown> = {}): DecodedMsg =>
  msgOf('MsgAddGovernanceFrameworkDocument', {
    corporation: POLICY,
    version: 2,
    docLanguage: 'fr',
    docUrl: 'https://example.com/fr.pdf',
    docDigestSri: 'sha384-fr',
    ...over,
  })

const add = (height: number, attrs: Record<string, string>, msg = addMsg(), over?: Parameters<typeof txBatch>[1]) =>
  run(addDocument, height, msg, gf('add_governance_framework_document', attrs), over)

const items = (type?: string) =>
  t
    .db('activity_items')
    .where((b) => (type ? b.where('entity_type', type) : b))
    .orderBy('id')

const row = (def: EntityDef, id: number, height: number) => t.store.get(t.db, def, id, height)

describe('add_governance_framework_document', () => {
  test('G7 G20 a new corporation version and document: both items, the draft has no activation, the document carries modified', async () => {
    await add(10, { gfv_id: '20', gfd_id: '30', corporation_id: '4' })
    const rows = await items()
    expect(rows.map((r) => [r.entity_type, r.entity_key, r.height])).toEqual([
      ['GOVERNANCE_FRAMEWORK_VERSION', '20', '10'],
      ['GOVERNANCE_FRAMEWORK_DOCUMENT', '30', '10'],
    ])
    expect(rows[0].changes).toEqual({
      id: '20',
      ecosystem_id: null,
      corporation_id: '4',
      created: whole(10),
      version: 2,
      active_since: null,
      acceptance_deadline: null,
    })
    expect(rows[1].changes).toEqual({
      id: '30',
      gfv_id: '20',
      created: whole(10),
      language: 'fr',
      url: 'https://example.com/fr.pdf',
      digest_sri: 'sha384-fr',
      creation_fee: null,
      modified: exact(10),
    })
    expect(rows[0].previous).toEqual({})
    for (const r of rows) {
      expect(r.corporation_id).toBe('4')
      expect(r.vs_ids).toEqual(['7'])
      expect(r.origin).toBe('TX')
      expect(r.network).toBe(false)
    }
    expect(await row(GOVERNANCE_FRAMEWORK_VERSION, 20, 10)).toMatchObject({
      fields: { corporation_id: 4n, active_since: null, acceptance_deadline: null },
    })
  })

  test('G7 G21 a message naming an ecosystem makes the version the ecosystem own and links its entry', async () => {
    await add(10, { gfv_id: '20', gfd_id: '30', corporation_id: '4' }, addMsg({ ecosystemId: 2n }))
    const [version] = await items('GOVERNANCE_FRAMEWORK_VERSION')
    expect(version.changes).toMatchObject({ ecosystem_id: '2', corporation_id: null })
    expect(version.vs_ids).toEqual(['8'])
    expect((await items('GOVERNANCE_FRAMEWORK_DOCUMENT'))[0].vs_ids).toEqual(['8'])
  })

  test('G7 a version that exists takes the document only, a new language makes a new document', async () => {
    await add(10, { gfv_id: '10', gfd_id: '30', corporation_id: '4' }, addMsg({ version: 1 }))
    expect((await items()).map((r) => r.entity_type)).toEqual(['GOVERNANCE_FRAMEWORK_DOCUMENT'])
    expect(await row(GOVERNANCE_FRAMEWORK_DOCUMENT, 30, 10)).toMatchObject({
      fields: { gfv_id: 10n, language: 'fr', modified: timeAt(10) },
    })
  })

  test('G7 G15 an add on a document that exists changes url and digest only, the language keeps its spelling', async () => {
    await add(10, { gfv_id: '20', gfd_id: '30', corporation_id: '4' })
    await add(
      11,
      { gfv_id: '20', gfd_id: '30', corporation_id: '4' },
      addMsg({ docLanguage: 'FR', docUrl: 'https://example.com/v2.pdf' })
    )
    const rows = await items('GOVERNANCE_FRAMEWORK_DOCUMENT')
    expect(rows).toHaveLength(2)
    expect(rows[1].changes).toEqual({ url: 'https://example.com/v2.pdf', digest_sri: 'sha384-fr', modified: exact(11) })
    expect(rows[1].previous).toEqual({
      url: 'https://example.com/fr.pdf',
      digest_sri: 'sha384-fr',
      modified: exact(10),
    })
    expect((await row(GOVERNANCE_FRAMEWORK_DOCUMENT, 30, 11))?.fields).toMatchObject({
      language: 'fr',
      created: BigInt(Date.parse(whole(10))) * 1000000n,
      url: 'https://example.com/v2.pdf',
    })
    expect(await items('GOVERNANCE_FRAMEWORK_VERSION')).toHaveLength(1)
  })

  test('G8 G35 N9 a network add of a new draft lists it, with no owner and no acting corporation', async () => {
    await add(10, { gfv_id: '20', gfd_id: '30', msg: '{}' }, addMsg({ network: true, version: 2, corporation: '' }), {
      origin: 'PROPOSAL',
      proposalId: '5',
      signer: COUNCIL,
    })
    const rows = await items()
    expect(rows.map((r) => r.entity_type)).toEqual([
      'GOVERNANCE_FRAMEWORK_VERSION',
      'GOVERNANCE_FRAMEWORK_DOCUMENT',
      'NETWORK_GOVERNANCE',
    ])
    expect(rows[0].changes).toMatchObject({ ecosystem_id: null, corporation_id: null, version: 2, active_since: null })
    expect(rows[2].changes).toEqual({ network_governance_framework_versions: ['1', '20'] })
    expect(rows[2].previous).toEqual({ network_governance_framework_versions: ['1'] })
    for (const r of rows) {
      expect(r.network).toBe(true)
      expect(r.corporation_id).toBeNull()
      expect(r.vs_ids).toEqual([])
      expect(r.origin).toBe('PROPOSAL')
    }
  })

  test('A5 a network add on the existing draft writes an empty NETWORK_GOVERNANCE item and no version', async () => {
    const network = { origin: 'PROPOSAL' as const, proposalId: '5', signer: COUNCIL }
    await add(10, { gfv_id: '20', gfd_id: '30', msg: '{}' }, addMsg({ network: true, corporation: '' }), network)
    await add(
      11,
      { gfv_id: '20', gfd_id: '31', msg: '{}' },
      addMsg({ network: true, corporation: '', docLanguage: 'de' }),
      network
    )
    const rows = await items()
    expect(rows.slice(3).map((r) => [r.entity_type, r.entity_key])).toEqual([
      ['GOVERNANCE_FRAMEWORK_DOCUMENT', '31'],
      ['NETWORK_GOVERNANCE', NETWORK_KEY],
    ])
    expect(rows[4].changes).toEqual({})
    expect(await t.db('network_governance_v').where('valid_to', null)).toHaveLength(1)
  })

  test('creation_fee of a new document is the fee of the event, "0" included, and an update keeps it', async () => {
    await add(10, { gfv_id: '20', gfd_id: '30', corporation_id: '4', creation_fee: '250' })
    await add(11, { gfv_id: '20', gfd_id: '31', corporation_id: '4', creation_fee: '0' }, addMsg({ docLanguage: 'de' }))
    await add(12, { gfv_id: '20', gfd_id: '30', corporation_id: '4' }, addMsg({ docUrl: 'https://example.com/v2.pdf' }))
    const fee = async (id: number) => (await row(GOVERNANCE_FRAMEWORK_DOCUMENT, id, 12))?.fields.creation_fee
    expect(await fee(30)).toEqual({ denom: 'uvna', amount: '250' })
    expect(await fee(31)).toEqual({ denom: 'uvna', amount: '0' })
    const rows = await items('GOVERNANCE_FRAMEWORK_DOCUMENT')
    expect(rows[0].changes.creation_fee).toEqual({ denom: 'uvna', amount: '250' })
    expect(rows[2].changes).not.toHaveProperty('creation_fee')
  })

  test('an add without a message is refused', async () => {
    await expect(
      run(
        addDocument,
        10,
        null as unknown as DecodedMsg,
        gf('add_governance_framework_document', { gfv_id: '20', gfd_id: '30', corporation_id: '4' })
      )
    ).rejects.toThrow()
  })
})

describe('increase_active_governance_framework_version', () => {
  const increase = (height: number, attrs: Record<string, string>, over?: Parameters<typeof txBatch>[1]) =>
    run(
      increaseVersion,
      height,
      msgOf('MsgIncreaseActiveGovernanceFrameworkVersion', {}),
      gf('increase_active_governance_framework_version', {
        gfv_id: '10',
        version: '2',
        active_since: whole(20),
        acceptance_deadline: iso(timeAt(20) - (timeAt(20) % SEC) + 600n * SEC),
        ...attrs,
      }),
      over
    )

  test('G9 G20 a corporation increase activates the version and moves the corporation', async () => {
    await add(10, { gfv_id: '20', gfd_id: '30', corporation_id: '4' })
    await increase(20, { gfv_id: '20', corporation_id: '4' })
    const [gfv, subject] = (await items()).slice(2)
    expect(gfv).toMatchObject({ entity_type: 'GOVERNANCE_FRAMEWORK_VERSION', entity_key: '20', corporation_id: '4' })
    const deadlineText = iso(timeAt(20) - (timeAt(20) % SEC) + 600n * SEC)
    expect(gfv.changes).toEqual({ active_since: whole(20), acceptance_deadline: deadlineText })
    expect(gfv.previous).toEqual({ active_since: null, acceptance_deadline: null })
    expect(gfv.vs_ids).toEqual(['7'])
    expect(subject).toMatchObject({ entity_type: 'CORPORATION', entity_key: '4' })
    expect(subject.changes).toEqual({
      active_version: 2,
      acceptance_deadline: iso(timeAt(20) - (timeAt(20) % SEC) + 600n * SEC),
      modified: exact(20),
    })
    expect(subject.previous).toEqual({ active_version: 1, acceptance_deadline: null, modified: iso(T0) })
    expect((await row(CORPORATION, 4, 20))?.fields).toMatchObject({ active_version: 2 })
  })

  test('G3 A2 the deadline is stored on the version and in its item, and a later activation keeps the earlier one', async () => {
    await add(10, { gfv_id: '20', gfd_id: '30', corporation_id: '4' })
    await add(11, { gfv_id: '21', gfd_id: '31', corporation_id: '4' }, addMsg({ version: 3 }))
    await increase(20, { gfv_id: '20', corporation_id: '4' })
    await increase(30, { gfv_id: '21', version: '3', corporation_id: '4', acceptance_deadline: whole(40) })
    const deadline = (id: number, h: number) =>
      row(GOVERNANCE_FRAMEWORK_VERSION, id, h).then((v) => v?.fields.acceptance_deadline)
    expect(await deadline(20, 30)).toBe(BigInt(Date.parse(whole(20))) * 1000000n + 600n * SEC)
    expect(await deadline(21, 30)).toBe(BigInt(Date.parse(whole(40))) * 1000000n)
    expect((await row(CORPORATION, 4, 30))?.fields).toMatchObject({ active_version: 3 })
    const shown = (await items('GOVERNANCE_FRAMEWORK_VERSION')).map((r) => r.changes.acceptance_deadline)
    expect(shown.slice(0, 2)).toEqual([null, null])
    expect(shown[3]).toBe(whole(40))
  })

  test('G9 an ecosystem increase moves the ecosystem and links its entry', async () => {
    await add(10, { gfv_id: '20', gfd_id: '30', corporation_id: '4' }, addMsg({ ecosystemId: 2n }))
    await increase(20, { gfv_id: '20', corporation_id: '4', ecosystem_id: '2' })
    const subject = (await items('ECOSYSTEM'))[0]
    expect(subject.changes).toMatchObject({ active_version: 2 })
    expect(subject.vs_ids).toEqual(['8'])
    expect((await row(ECOSYSTEM, 2, 20))?.fields).toMatchObject({ active_version: 2 })
  })

  test('G10 N8 the network increase sets the version and the framework deadline, with no acting corporation', async () => {
    await add(10, { gfv_id: '20', gfd_id: '30', msg: '{}' }, addMsg({ network: true, corporation: '' }), {
      origin: 'PROPOSAL',
      proposalId: '5',
      signer: COUNCIL,
    })
    await increase(
      20,
      { gfv_id: '20', network: 'true', msg: '{}' },
      { origin: 'PROPOSAL', proposalId: '6', signer: COUNCIL }
    )
    const rows = (await items()).slice(3)
    expect(rows.map((r) => r.entity_type)).toEqual(['GOVERNANCE_FRAMEWORK_VERSION', 'NETWORK_GOVERNANCE'])
    expect(rows[0].changes).toEqual({
      active_since: whole(20),
      acceptance_deadline: iso(timeAt(20) - (timeAt(20) % SEC) + 600n * SEC),
    })
    expect(rows[1].changes).toEqual({ ngf_acceptance_deadline: iso(timeAt(20) - (timeAt(20) % SEC) + 600n * SEC) })
    expect(rows[1].previous).toEqual({ ngf_acceptance_deadline: null })
    for (const r of rows) {
      expect(r.corporation_id).toBeNull()
      expect(r.network).toBe(true)
    }
    expect((await row(NETWORK_GOVERNANCE, 1, 20))?.fields.ngf_acceptance_deadline).toBe(
      BigInt(Date.parse(whole(20))) * 1000000n + 600n * SEC
    )
  })

  test('an increase of a version that is not indexed is refused', async () => {
    await expect(increase(20, { gfv_id: '99', corporation_id: '4' })).rejects.toThrow('not indexed')
  })
})

describe('accept_governance_framework_version', () => {
  const accept = (height: number, attrs: Record<string, string>, over?: Parameters<typeof txBatch>[1]) =>
    run(
      acceptVersion,
      height,
      msgOf('MsgAcceptGovernanceFrameworkVersion', {}),
      gf('accept_governance_framework_version', { corporation_id: '5', version: '1', now: whole(20), ...attrs }),
      over
    )

  test('AC1 AC2 AC4 the first acceptance creates the row, a later one replaces it under the same entry', async () => {
    await accept(20, { ecosystem_id: '2' })
    const first = await items('ECOSYSTEM_ACCEPTANCE')
    expect(first[0].entity_key).toBe('2/5')
    expect(first[0].changes).toEqual({ ecosystem_id: '2', corporation_id: '5', version: 1, accepted: whole(20) })
    expect(first[0].vs_ids).toEqual(['8'])
    expect(first[0].corp_all).toBe(true)
    expect(first[0].corporation_ids).toEqual(['5'])
    await accept(30, { ecosystem_id: '2', version: '2', now: whole(30) })
    const second = (await items('ECOSYSTEM_ACCEPTANCE'))[1]
    expect(second.changes).toEqual({ version: 2, accepted: whole(30) })
    expect(second.previous).toEqual({ version: 1, accepted: whole(20) })
    const rows = await t.db('ecosystem_acceptance_v').orderBy('valid_from')
    expect(rows.map((r) => [r.entry_id, r.valid_from, r.valid_to, r.version])).toEqual([
      [rows[0].entry_id, '20', '30', 1],
      [rows[0].entry_id, '30', null, 2],
    ])
    expect(await t.db('ecosystem_acceptance_keys')).toHaveLength(1)
  })

  test('AC3 an acceptance of the network framework sets the corporation version', async () => {
    await accept(20, { network: 'true', version: '3' }, { signer: COUNCIL })
    const [item] = await items('CORPORATION')
    expect(item.changes).toEqual({ accepted_ngf_version: 3, modified: exact(20) })
    expect(item.previous).toEqual({ accepted_ngf_version: 1, modified: iso(T0) })
    expect((await row(CORPORATION, 5, 20))?.fields.accepted_ngf_version).toBe(3)
    expect(await items('ECOSYSTEM_ACCEPTANCE')).toHaveLength(0)
  })

  test('an acceptance by a corporation that is not indexed is refused', async () => {
    await expect(accept(20, { network: 'true', corporation_id: '99' })).rejects.toThrow('not indexed')
  })
})
