import { toBech32 } from '@cosmjs/encoding'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { genesisSource } from '../../../src/core/activity/item_writer'
import { writeEntity } from '../../../src/core/activity/write_entity'
import type { ChainEvent, EntityDef, Fields } from '../../../src/core/types'
import { CORPORATION } from '../../../src/modules/co/entities'
import { ECOSYSTEM } from '../../../src/modules/ec/entities'
import { checkAcceptance, loadEcosystemRows } from '../../../src/modules/gf/acceptance_rows'
import {
  ECOSYSTEM_ACCEPTANCE,
  GOVERNANCE_FRAMEWORK_DOCUMENT,
  GOVERNANCE_FRAMEWORK_VERSION,
  NETWORK_GOVERNANCE,
} from '../../../src/modules/gf/entities'
import { VERIFIABLE_SERVICE } from '../../../src/modules/vs/entities'
import { blockCtx, chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from '../core/harness'

let t: TestDb

const SEC = 1000000000n
const T0 = 1764597200n * SEC
const timeAt = (height: number): bigint => T0 + BigInt(height) * SEC + 123456789n
const at = (s: number): bigint => T0 + BigInt(s) * SEC
const SIGNER = toBech32('verana', new Uint8Array(20).fill(1))

beforeEach(async () => {
  t = await openTestDb({}, [])
})
afterEach(async () => {
  await t.close()
})

interface Write {
  def: EntityDef
  id: number
  key?: string
  fields: Fields
  height: number
  event?: ChainEvent
  genesis?: boolean
}

async function write(w: Write) {
  return t.db.transaction(async (trx) => {
    const timeNs = timeAt(w.height)
    const event = w.event ?? chainEvent('x', {}, { module: 'gf' })
    const source = w.genesis
      ? genesisSource(blockCtx(t, trx, w.height, timeNs), w.height, timeNs)
      : handlerCtx(t, trx, w.height, timeNs, txBatch(null, { events: [event], signer: SIGNER }), event)
    const { item } = await writeEntity(source, w.def, w.id, w.key ?? String(w.id), w.fields)
    await t.items.flush(trx)
    return item
  })
}

const newEntry = (def: EntityDef, key: string) => t.db.transaction((trx) => t.store.newEntry(trx, def, key))
const put = (def: EntityDef, id: number, height: number, fields: Fields) =>
  t.db.transaction((trx) => t.store.write(trx, def, id, height, fields))

const putVs = (id: number, owner: number, height = 1) =>
  put(VERIFIABLE_SERVICE, id, height, {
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

const putCorporation = (id: number, vs: number, height: number, accepted = 1) =>
  put(CORPORATION, id, height, {
    id,
    policy_address: toBech32('verana', new Uint8Array(20).fill(100 + id)),
    created: T0,
    language: 'en',
    vs_id: vs,
    active_version: 1,
    sponsor_corporation_id: null,
    accepted_ngf_version: accepted,
    acceptance_deadline: null,
    modified: T0,
  })

const putEcosystem = (id: number, vs: number, height: number, over: Fields = {}) =>
  put(ECOSYSTEM, id, height, {
    id,
    vs_id: vs,
    created: T0,
    archived: false,
    language: 'en',
    active_version: 1,
    acceptance_deadline: null,
    archived_at: null,
    creation_fee: null,
    modified: T0,
    ...over,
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

describe('versions and documents', () => {
  test('G20 the create item carries the stored state, the deadline of the version included', async () => {
    await putVs(8, 4)
    await putEcosystem(2, 8, 5)
    const item = await write({
      def: GOVERNANCE_FRAMEWORK_VERSION,
      id: 11,
      fields: version(11, { ecosystem_id: 2 }, 1, { acceptance_deadline: at(900) }),
      height: 10,
    })
    expect(item.changes).toEqual({
      acceptance_deadline: '2025-12-01T14:08:20Z',
      id: '11',
      ecosystem_id: '2',
      corporation_id: null,
      created: '2025-12-01T13:53:20Z',
      version: 1,
      active_since: '2025-12-01T13:53:20Z',
    })
    expect((await t.store.get(t.db, GOVERNANCE_FRAMEWORK_VERSION, 11, 10))?.fields.acceptance_deadline).toBe(at(900))
  })

  test('A2 the deadline is versioned: a later write at another height keeps the earlier row and a later activation replaces it', async () => {
    await putVs(8, 4)
    await putEcosystem(2, 8, 5)
    await write({ def: GOVERNANCE_FRAMEWORK_VERSION, id: 11, fields: version(11, { ecosystem_id: 2 }, 1), height: 10 })
    const increase = await write({
      def: GOVERNANCE_FRAMEWORK_VERSION,
      id: 11,
      fields: { active_since: at(30), acceptance_deadline: at(60) },
      height: 30,
    })
    expect(increase.changes).toEqual({
      active_since: '2025-12-01T13:53:50Z',
      acceptance_deadline: '2025-12-01T13:54:20Z',
    })
    expect(increase.previous).toEqual({ active_since: '2025-12-01T13:53:20Z', acceptance_deadline: null })
    await put(GOVERNANCE_FRAMEWORK_VERSION, 11, 40, { acceptance_deadline: at(90) })
    const deadline = async (height: number) =>
      (await t.store.get(t.db, GOVERNANCE_FRAMEWORK_VERSION, 11, height))?.fields.acceptance_deadline
    expect(await deadline(10)).toBeNull()
    expect(await deadline(35)).toBe(at(60))
    expect(await deadline(45)).toBe(at(90))
  })

  test('G21 a version of an ecosystem links the ecosystem entry, a version of a corporation all its entries, the network none', async () => {
    await putVs(8, 4)
    await putVs(3, 4)
    await putCorporation(4, 3, 1)
    await putEcosystem(2, 8, 5)
    const ecosystem = await write({
      def: GOVERNANCE_FRAMEWORK_VERSION,
      id: 11,
      fields: version(11, { ecosystem_id: 2 }, 1),
      height: 10,
    })
    expect(ecosystem.routing).toMatchObject({ vsIds: [8], corporationIds: [4], corpAll: false, network: false })
    const corporation = await write({
      def: GOVERNANCE_FRAMEWORK_VERSION,
      id: 12,
      fields: version(12, { corporation_id: 4 }, 1),
      height: 10,
    })
    expect(corporation.routing).toMatchObject({ vsIds: [3], corporationIds: [4], corpAll: true, network: false })
    const network = await write({ def: GOVERNANCE_FRAMEWORK_VERSION, id: 1, fields: version(1, {}, 1), height: 10 })
    expect(network.routing).toMatchObject({ vsIds: [], corporationIds: [], corpAll: false, network: true })
  })

  test('G2 a document follows its version: a network document is network scope, one of a corporation links its entries', async () => {
    await putVs(3, 4)
    await putCorporation(4, 3, 1)
    await write({ def: GOVERNANCE_FRAMEWORK_VERSION, id: 1, fields: version(1, {}, 1), height: 10 })
    await write({
      def: GOVERNANCE_FRAMEWORK_VERSION,
      id: 12,
      fields: version(12, { corporation_id: 4 }, 1),
      height: 10,
    })
    const doc = (id: number, gfv: number) => ({
      id,
      gfv_id: gfv,
      created: T0,
      language: 'en',
      url: 'https://example.com/a',
      digest_sri: 'sha384-x',
    })
    const network = await write({ def: GOVERNANCE_FRAMEWORK_DOCUMENT, id: 1, fields: doc(1, 1), height: 10 })
    expect(network.routing).toMatchObject({ vsIds: [], network: true })
    const corporation = await write({ def: GOVERNANCE_FRAMEWORK_DOCUMENT, id: 2, fields: doc(2, 12), height: 10 })
    expect(corporation.routing).toMatchObject({ vsIds: [3], corporationIds: [4], corpAll: true, network: false })
  })

  test('G20 a created document has the stored fields and no modified; an update carries url, digest_sri and modified', async () => {
    await write({ def: GOVERNANCE_FRAMEWORK_VERSION, id: 1, fields: version(1, {}, 1), height: 10 })
    const created = await write({
      def: GOVERNANCE_FRAMEWORK_DOCUMENT,
      id: 1,
      fields: { id: 1, gfv_id: 1, created: T0, language: 'EN', url: 'u1', digest_sri: 'd1' },
      height: 10,
    })
    expect(created.changes).toEqual({
      id: '1',
      gfv_id: '1',
      created: '2025-12-01T13:53:20Z',
      language: 'EN',
      url: 'u1',
      digest_sri: 'd1',
    })
    const updated = await write({
      def: GOVERNANCE_FRAMEWORK_DOCUMENT,
      id: 1,
      fields: { url: 'u2', digest_sri: 'd2', modified: timeAt(20) },
      height: 20,
    })
    expect(updated.changes).toEqual({ url: 'u2', digest_sri: 'd2', modified: '2025-12-01T13:53:40.123456789Z' })
    expect(updated.previous).toEqual({ url: 'u1', digest_sri: 'd1', modified: null })
    const row = await t.store.get(t.db, GOVERNANCE_FRAMEWORK_DOCUMENT, 1, 20)
    expect(row?.fields).toMatchObject({ language: 'EN', url: 'u2', modified: timeAt(20) })
  })

  test('A8 documents of a version come back in folded language order, ties by id', async () => {
    await write({ def: GOVERNANCE_FRAMEWORK_VERSION, id: 1, fields: version(1, {}, 1), height: 10 })
    const langs = ['fr', 'EN', 'de-CH', 'en-us', 'DE', 'dea']
    let id = 1
    for (const language of langs)
      await write({
        def: GOVERNANCE_FRAMEWORK_DOCUMENT,
        id,
        fields: { id: id++, gfv_id: 1, created: T0, language, url: 'u', digest_sri: 'd' },
        height: 10,
      })
    await put(GOVERNANCE_FRAMEWORK_DOCUMENT, 5, 20, { url: 'u2' })
    const rows = await t.db.raw(
      `SELECT language, language_key FROM governance_framework_document_v
       WHERE gfv_id = 1 AND valid_to IS NULL ORDER BY language_key, entry_id`
    )
    expect(rows.rows.map((r: { language: string }) => r.language)).toEqual(['DE', 'de-CH', 'dea', 'EN', 'en-us', 'fr'])
    const found = await t.db.raw(
      `SELECT entry_id FROM governance_framework_document_v WHERE gfv_id = 1 AND valid_to IS NULL AND language_key = 'de'`
    )
    expect(found.rows).toEqual([{ entry_id: '5' }])
  })

  test('the genesis item of a version carries the stored state and previous {}', async () => {
    const item = await write({
      def: GOVERNANCE_FRAMEWORK_VERSION,
      id: 1,
      fields: version(1, {}, 1, { acceptance_deadline: null }),
      height: 5,
      genesis: true,
    })
    expect(item.origin).toBe('GENESIS')
    expect(item.previous).toEqual({})
    expect(item.changes).toMatchObject({ acceptance_deadline: null })
    expect(item.routing.network).toBe(true)
  })
})

describe('acceptances and the network framework', () => {
  test('A4 one entry per pair: a second acceptance is a new version row of the same entry', async () => {
    await putVs(8, 4)
    await putVs(3, 4)
    await putEcosystem(2, 8, 5)
    const entry = await newEntry(ECOSYSTEM_ACCEPTANCE, '2/10')
    const other = await newEntry(ECOSYSTEM_ACCEPTANCE, '2/11')
    expect(other).toBe(entry + 1)
    const first = await write({
      def: ECOSYSTEM_ACCEPTANCE,
      id: entry,
      key: '2/10',
      fields: { ecosystem_id: 2, corporation_id: 10, version: 1, accepted: at(20) },
      height: 20,
    })
    const again = await write({
      def: ECOSYSTEM_ACCEPTANCE,
      id: entry,
      key: '2/10',
      fields: { version: 2, accepted: at(40) },
      height: 40,
    })
    expect(first.changes).toEqual({
      ecosystem_id: '2',
      corporation_id: '10',
      version: 1,
      accepted: '2025-12-01T13:53:40Z',
    })
    expect(again.changes).toEqual({ version: 2, accepted: '2025-12-01T13:54:00Z' })
    expect(again.previous).toEqual({ version: 1, accepted: '2025-12-01T13:53:40Z' })
    expect(await t.store.liveKey(t.db, ECOSYSTEM_ACCEPTANCE, '2/10')).toBe(entry)
    const at30 = await t.store.get(t.db, ECOSYSTEM_ACCEPTANCE, entry, 30)
    const at50 = await t.store.get(t.db, ECOSYSTEM_ACCEPTANCE, entry, 50)
    expect([at30?.fields.version, at50?.fields.version, at50?.key]).toEqual([1, 2, '2/10'])
    expect(first.entityKey).toBe('2/10')
  })

  test('G21 an acceptance links the ecosystem entry and every entry of the accepting corporation', async () => {
    await putVs(8, 4)
    await putVs(3, 7)
    await putCorporation(7, 3, 1)
    await putEcosystem(2, 8, 5)
    const entry = await newEntry(ECOSYSTEM_ACCEPTANCE, '2/7')
    const item = await write({
      def: ECOSYSTEM_ACCEPTANCE,
      id: entry,
      key: '2/7',
      fields: { ecosystem_id: 2, corporation_id: 7, version: 1, accepted: at(20) },
      height: 20,
    })
    expect(item.routing).toMatchObject({ vsIds: [8], corporationIds: [7], corpAll: true, network: false })
  })

  test('G22 the network framework is one singleton entry in network scope; the list appends and keeps order', async () => {
    const entry = await newEntry(NETWORK_GOVERNANCE, 'network')
    expect(await t.store.liveKey(t.db, NETWORK_GOVERNANCE, 'network')).toBe(entry)
    const genesis = await write({
      def: NETWORK_GOVERNANCE,
      id: entry,
      key: 'network',
      fields: { network_governance_framework_versions: [1], ngf_acceptance_deadline: null },
      height: 5,
      genesis: true,
    })
    expect(genesis.changes).toEqual({ network_governance_framework_versions: ['1'], ngf_acceptance_deadline: null })
    expect(genesis.routing).toMatchObject({ network: true, vsIds: [] })
    const added = await write({
      def: NETWORK_GOVERNANCE,
      id: entry,
      key: 'network',
      fields: { network_governance_framework_versions: [1, 8] },
      height: 10,
    })
    expect(added.changes).toEqual({ network_governance_framework_versions: ['1', '8'] })
    expect(added.previous).toEqual({ network_governance_framework_versions: ['1'] })
    const increased = await write({
      def: NETWORK_GOVERNANCE,
      id: entry,
      key: 'network',
      fields: { ngf_acceptance_deadline: at(60) },
      height: 20,
    })
    expect(increased.changes).toEqual({ ngf_acceptance_deadline: '2025-12-01T13:54:20Z' })
    const row = await t.store.get(t.db, NETWORK_GOVERNANCE, entry, 20)
    expect(row?.fields.network_governance_framework_versions).toEqual([1n, 8n])
  })
})

describe('Check Acceptance over the stored rows', () => {
  // ecosystem 2 owned by corporation 4, versions 1 and 2 (activated at 30 with a deadline at 90), acceptances of 10 and 11
  const setup = async () => {
    await putVs(8, 4)
    await putVs(3, 4)
    await putCorporation(4, 3, 1)
    await putCorporation(10, 3, 1)
    await putCorporation(11, 3, 1)
    await putEcosystem(2, 8, 5)
    await put(GOVERNANCE_FRAMEWORK_VERSION, 11, 5, version(11, { ecosystem_id: 2 }, 1))
    await put(GOVERNANCE_FRAMEWORK_VERSION, 12, 8, version(12, { ecosystem_id: 2 }, 2, { active_since: null }))
    const a = await newEntry(ECOSYSTEM_ACCEPTANCE, '2/10')
    await put(ECOSYSTEM_ACCEPTANCE, a, 20, { ecosystem_id: 2, corporation_id: 10, version: 1, accepted: at(20) })
    await put(GOVERNANCE_FRAMEWORK_VERSION, 12, 30, { active_since: at(30), acceptance_deadline: at(90) })
    await putEcosystem(2, 8, 30, { active_version: 2, acceptance_deadline: at(90) })
    const b = await newEntry(ECOSYSTEM_ACCEPTANCE, '2/11')
    await put(ECOSYSTEM_ACCEPTANCE, b, 35, { ecosystem_id: 2, corporation_id: 11, version: 2, accepted: at(35) })
    return { a, b }
  }
  const check = (corporation: number, tNs: bigint, height: number) =>
    checkAcceptance(t.store, t.db, 2, corporation, tNs, height)

  test('AC16 a stale acceptance passes in grace, judged at t, and not after the deadline', async () => {
    await setup()
    expect(await check(10, at(60), 40)).toMatchObject({
      controllerCorporationId: 4,
      isController: false,
      versionInForce: 2,
      versionInForceGfvId: 12,
      activeSince: at(30),
      acceptanceDeadline: at(90),
      acceptedVersion: 1,
      acceptedAt: at(20),
      accepted: false,
      inGrace: true,
      passes: true,
    })
    expect(await check(10, at(90), 100)).toMatchObject({ accepted: false, inGrace: false, passes: false })
    expect(await check(10, at(89) + 999999999n, 100)).toMatchObject({ inGrace: true })
  })

  test('the controller passes with no row, a current acceptance is accepted', async () => {
    await setup()
    expect(await check(4, at(120), 40)).toMatchObject({ isController: true, acceptedVersion: null, passes: true })
    expect(await check(11, at(120), 40)).toMatchObject({ accepted: true, inGrace: false, passes: true })
  })

  test('A6 an earlier block gives the earlier rows: version 1 in force before the increase', async () => {
    await setup()
    expect(await check(10, at(25), 25)).toMatchObject({
      versionInForce: 1,
      versionInForceGfvId: 11,
      acceptanceDeadline: null,
      accepted: true,
      passes: true,
    })
    expect(await check(11, at(25), 25)).toMatchObject({ acceptedVersion: null, accepted: false, passes: false })
  })

  test('a corporation that never accepted has no grace even before the deadline', async () => {
    await setup()
    await putCorporation(12, 3, 1)
    expect(await check(12, at(50), 40)).toMatchObject({ acceptedVersion: null, inGrace: false, passes: false })
  })

  test('404 cases are null: no ecosystem at that block, no corporation at that block', async () => {
    await setup()
    expect(await check(10, at(1), 4)).toBeNull()
    await putCorporation(20, 3, 50)
    expect(await check(20, at(60), 40)).toBeNull()
    expect(await check(20, at(60), 60)).not.toBeNull()
    expect(await checkAcceptance(t.store, t.db, 99, 10, at(60), 40)).toBeNull()
  })

  test('A2 an ecosystem at a version with no row is served from the ecosystem', async () => {
    await putVs(8, 4)
    await putCorporation(4, 3, 1)
    await putCorporation(10, 3, 1)
    await putEcosystem(2, 8, 5, { active_version: 2, acceptance_deadline: at(90) })
    const a = await newEntry(ECOSYSTEM_ACCEPTANCE, '2/10')
    await put(ECOSYSTEM_ACCEPTANCE, a, 6, { ecosystem_id: 2, corporation_id: 10, version: 1, accepted: at(6) })
    expect(await check(10, at(50), 10)).toMatchObject({
      versionInForce: 2,
      versionInForceGfvId: null,
      activeSince: null,
      acceptanceDeadline: at(90),
      inGrace: true,
    })
  })

  test('loadEcosystemRows is null for an ecosystem that is not there yet', async () => {
    await setup()
    expect(await loadEcosystemRows(t.store, t.db, 2, 10, 4)).toBeNull()
    expect(await loadEcosystemRows(t.store, t.db, 2, 10, 40)).toMatchObject({ activeVersion: 2, controller: 4 })
  })
})
