import { toBech32 } from '@cosmjs/encoding'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { modifiedOf } from '../../../src/api/framework'
import { genesisSource } from '../../../src/core/activity/item_writer'
import { writeEntity } from '../../../src/core/activity/write_entity'
import { corporationOf, setPolicy } from '../../../src/core/store/policy_map'
import type { ChainEvent, DecodedMsg, EntityDef, Fields } from '../../../src/core/types'
import {
  CORPORATION,
  GOVERNANCE_FRAMEWORK_DOCUMENT,
  GOVERNANCE_FRAMEWORK_VERSION,
} from '../../../src/modules/co/entities'
import { GROUP, GROUP_PROPOSAL } from '../../../src/modules/group/entities'
import { dropMember, membersAt, putMember } from '../../../src/modules/group/members'
import { VALIDATOR } from '../../../src/modules/poa/entities'
import { VERIFIABLE_SERVICE } from '../../../src/modules/vs/entities'
import { closeVidRow, openVidRow, vidRefsOfBlock, vidRowsOf } from '../../../src/modules/vs/vid_history'
import { blockCtx, chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from '../core/harness'

let t: TestDb

const SEC = 1000000000n
const T0 = 1764597200n * SEC
const timeAt = (height: number): bigint => T0 + BigInt(height) * SEC + 123456789n

const addr = (n: number): string => toBech32('verana', new Uint8Array(20).fill(n))
const POLICY = addr(1)
const OTHER = addr(2)
const COUNCIL = addr(3)
const CREATOR = addr(4)
const M1 = addr(5)
const M2 = addr(6)
const NEWBIE = addr(7)
const GONE = addr(8)
const LEAVER = addr(9)
const VOTER = addr(10)
const SEED1 = addr(11)
const SEED2 = addr(12)
const VS_ACC = addr(13)
const _VS_NEW = addr(14)

beforeEach(async () => {
  t = await openTestDb({ corporationOf }, [])
})
afterEach(async () => {
  await t.close()
})

const msg = (typeUrl: string, value: Record<string, unknown>): DecodedMsg => ({ typeUrl, value, inner: null })

interface Write {
  def: EntityDef
  id: number
  fields: Fields
  height: number
  msg?: DecodedMsg | null
  events?: ChainEvent[]
  event?: ChainEvent
  genesis?: boolean
}

// create-or-update through the shared helper, flush, and return the stored item
async function write(w: Write) {
  return t.db.transaction(async (trx) => {
    const timeNs = timeAt(w.height)
    const event = w.event ?? chainEvent('x', {})
    const batch = txBatch(w.msg ?? null, { events: w.events ?? [event] })
    const source = w.genesis
      ? genesisSource(blockCtx(t, trx, w.height, timeNs), w.height, timeNs)
      : handlerCtx(t, trx, w.height, timeNs, batch, event)
    const key = String(w.id)
    const { item } = await writeEntity(source, w.def, w.id, key, w.fields)
    await t.items.flush(trx)
    return item
  })
}

const _rows = (table: string) => t.db(table).orderBy('id')

describe('migrations of M2 (tables and indexes)', () => {
  test('every M2 table exists with the indexes the list methods use', async () => {
    const tables = [
      'policy_map',
      'corporation_v',
      'governance_framework_version_v',
      'governance_framework_document_v',
      'verifiable_service_v',
      'vid_history',
      'group_state_v',
      'group_proposal_v',
      'group_members',
      'group_votes',
      'validator_seat_v',
      'validator_seat_keys',
      'validator_keys',
      'poa_settings',
    ]
    for (const table of tables) expect({ table, has: await t.db.schema.hasTable(table) }).toEqual({ table, has: true })
    const { rows: indexes } = await t.db.raw(
      'SELECT indexname FROM pg_indexes WHERE schemaname = current_schema() ORDER BY indexname'
    )
    const names = (indexes as { indexname: string }[]).map((r) => r.indexname)
    for (const index of [
      'corporation_v_policy_idx',
      'corporation_v_vs_idx',
      'corporation_v_modified_idx',
      'verifiable_service_v_corporation_idx',
      'verifiable_service_v_vs_account_idx',
      'verifiable_service_v_vid_idx',
      'verifiable_service_v_msg_types_idx',
      'verifiable_service_v_modified_idx',
      'vid_history_vs_idx',
      'vid_history_vid_idx',
      'vid_history_open_idx',
      'group_members_group_idx',
      'group_members_address_idx',
      'group_proposal_v_policy_idx',
      'group_proposal_v_status_idx',
      'group_proposal_v_proposers_idx',
      'group_proposal_v_modified_idx',
      'group_votes_proposal_idx',
      'group_votes_voter_idx',
      'validator_seat_v_status_idx',
      'validator_keys_account_idx',
      'policy_map_group_idx',
    ])
      expect(names).toContain(index)
  })

  test('vid_history holds one open row per entry and both replaced columns or none', async () => {
    await t.db.transaction(async (trx) => {
      await openVidRow(trx, { vsId: 1, vid: 'a', at: 1n, height: 1 })
    })
    await expect(t.db.transaction((trx) => openVidRow(trx, { vsId: 1, vid: 'b', at: 2n, height: 2 }))).rejects.toThrow(
      /vid_history_open_idx/
    )
    await expect(
      t.db.transaction((trx) => trx('vid_history').where('vs_id', '1').update({ replaced_at: '5' }))
    ).rejects.toThrow(/check/i)
  })
})

describe('modified (item kind)', () => {
  const vs = (over: Fields = {}): Fields => ({
    id: 3,
    corporation_id: 4,
    vid: 'did:example:a',
    vs_account: '',
    msg_types: [],
    period: null,
    spend_limit: [],
    fee_spend_limit: [],
    created: T0,
    ...over,
  })

  test('the item and the stored row carry the block time of the item, in changes and previous', async () => {
    const created = await write({ def: VERIFIABLE_SERVICE, id: 3, fields: vs(), height: 10 })
    expect(created.changes.modified).toBe('2025-12-01T13:53:30.123456789Z')
    expect(created.previous).toEqual({})
    const rotated = await write({ def: VERIFIABLE_SERVICE, id: 3, fields: { vid: 'did:example:b' }, height: 20 })
    expect(rotated.changes).toEqual({ vid: 'did:example:b', modified: '2025-12-01T13:53:40.123456789Z' })
    expect(rotated.previous).toEqual({ vid: 'did:example:a', modified: '2025-12-01T13:53:30.123456789Z' })
    const stored = await t.db('verifiable_service_v').where('entry_id', 3).orderBy('valid_from')
    expect(stored.map((r) => r.modified)).toEqual([timeAt(10).toString(), timeAt(20).toString()])
  })

  test('an update that changes no stored field still moves modified (budget-only update)', async () => {
    await write({ def: VERIFIABLE_SERVICE, id: 3, fields: vs(), height: 10 })
    const item = await write({ def: VERIFIABLE_SERVICE, id: 3, fields: {}, height: 30 })
    expect(Object.keys(item.changes)).toEqual(['modified'])
    expect(Object.keys(item.previous)).toEqual(['modified'])
  })

  test('the writer adds modified to an item emitted without the helper', async () => {
    const item = await t.db.transaction(async (trx) => {
      const ctx = handlerCtx(t, trx, 10, timeAt(10), txBatch(null), chainEvent('x', {}))
      return t.items.emit(ctx, CORPORATION, 4, '4', { language: 'en' })
    })
    expect(item.changes.modified).toBe('2025-12-01T13:53:30.123456789Z')
  })

  test('modifiedOf reads the version at the response block, created when there is no item', async () => {
    await write({ def: VERIFIABLE_SERVICE, id: 3, fields: vs(), height: 10 })
    await write({ def: VERIFIABLE_SERVICE, id: 3, fields: { vid: 'did:example:b' }, height: 20 })
    const at = async (height: number) =>
      modifiedOf((await t.store.get(t.db, VERIFIABLE_SERVICE, 3, height))?.fields as Fields)
    expect(await at(10)).toBe('2025-12-01T13:53:30.123456789Z')
    expect(await at(19)).toBe('2025-12-01T13:53:30.123456789Z')
    expect(await at(20)).toBe('2025-12-01T13:53:40.123456789Z')
    expect(modifiedOf({ created: T0 })).toBe('2025-12-01T13:53:20Z')
  })

  test('an entity without the field is not touched', async () => {
    const item = await write({
      def: GOVERNANCE_FRAMEWORK_VERSION,
      id: 9,
      fields: { id: 9, corporation_id: 4, created: T0, version: 1, active_since: T0 },
      height: 10,
    })
    expect(item.changes).not.toHaveProperty('modified')
  })
})

describe('entity items and their routing (digest section 2)', () => {
  const corporation = (over: Fields = {}): Fields => ({
    id: 4,
    policy_address: POLICY,
    created: T0,
    language: 'en',
    vs_id: 3,
    active_version: 1,
    sponsor_corporation_id: null,
    accepted_ngf_version: 1,
    acceptance_deadline: null,
    ...over,
  })

  const routeOf = async (id: number) => {
    const row = await t.db('activity_items').where('id', String(id)).first()
    return {
      vs_ids: row.vs_ids,
      corporation_ids: row.corporation_ids,
      corp_all: row.corp_all,
      vid_refs: row.vid_refs,
      accounts: row.accounts,
      network: row.network,
    }
  }

  test('CORPORATION links its entry and all its entries; an update adds the former entry', async () => {
    const created = await write({ def: CORPORATION, id: 4, fields: corporation(), height: 10 })
    expect(created.changes).toMatchObject({
      id: '4',
      policy_address: POLICY,
      language: 'en',
      vs_id: '3',
      active_version: 1,
    })
    expect(created.changes.sponsor_corporation_id).toBeNull()
    expect(await routeOf(created.id)).toEqual({
      vs_ids: ['3'],
      corporation_ids: ['4'],
      corp_all: true,
      vid_refs: [],
      accounts: [],
      network: false,
    })
    const updated = await write({ def: CORPORATION, id: 4, fields: { vs_id: 8 }, height: 20 })
    expect(updated.changes).toMatchObject({ vs_id: '8' })
    expect(updated.previous).toMatchObject({ vs_id: '3' })
    expect((await routeOf(updated.id)).vs_ids).toEqual(['3', '8'])
  })

  test("VERIFIABLE_SERVICE links itself, its owner and the identifier rows its event opened or closed; no account but the signer's", async () => {
    await t.db.transaction((trx) => openVidRow(trx, { vsId: 3, vid: 'did:a', at: timeAt(10), height: 10 }))
    const fields = {
      id: 3,
      corporation_id: 4,
      vid: 'did:a',
      vs_account: VS_ACC,
      msg_types: [],
      period: null,
      spend_limit: [],
      fee_spend_limit: [],
      created: T0,
    }
    const created = await write({
      def: VERIFIABLE_SERVICE,
      id: 3,
      fields,
      height: 10,
      event: chainEvent('register_verifiable_service', {}),
    })
    expect(await routeOf(created.id)).toMatchObject({
      vs_ids: ['3'],
      corporation_ids: ['4'],
      corp_all: false,
      vid_refs: ['1'],
      accounts: [],
    })
    // a rotation: the closed row and the new one, in this block only
    await t.db.transaction(async (trx) => {
      await closeVidRow(trx, { vsId: 3, at: timeAt(20), height: 20, transitionUntil: timeAt(20) + 60n * SEC })
      await openVidRow(trx, { vsId: 3, vid: 'did:b', at: timeAt(20), height: 20 })
    })
    const rotated = await write({
      def: VERIFIABLE_SERVICE,
      id: 3,
      fields: { vid: 'did:b' },
      height: 20,
      event: chainEvent('rotate_verifiable_identifier', { former: 'did:a' }),
    })
    expect(await routeOf(rotated.id)).toMatchObject({ vid_refs: ['1', '2'], accounts: [] })
    // an update in a later block links no identifier row
    const later = await write({ def: VERIFIABLE_SERVICE, id: 3, fields: {}, height: 30 })
    expect((await routeOf(later.id)).vid_refs).toEqual([])
  })

  test('GOVERNANCE_FRAMEWORK_VERSION and DOCUMENT link all entries of their corporation', async () => {
    const version = await write({
      def: GOVERNANCE_FRAMEWORK_VERSION,
      id: 7,
      fields: {
        id: 7,
        ecosystem_id: null,
        corporation_id: 4,
        created: T0,
        version: 1,
        active_since: T0,
        acceptance_deadline: null,
      },
      height: 10,
    })
    expect(await routeOf(version.id)).toMatchObject({ vs_ids: [], corporation_ids: ['4'], corp_all: true })
    const document = await write({
      def: GOVERNANCE_FRAMEWORK_DOCUMENT,
      id: 8,
      fields: { id: 8, gfv_id: 7, created: T0, language: 'en', url: 'https://x', digest_sri: 'sha384-x' },
      height: 10,
    })
    expect(await routeOf(document.id)).toMatchObject({ corporation_ids: ['4'], corp_all: true })
  })

  const group = (over: Fields = {}): Fields => ({
    group_id: 5,
    version: 1,
    total_weight: '3',
    metadata: '',
    created_at: T0,
    policy_address: POLICY,
    policy_version: 1,
    decision_policy: { '@type': '/cosmos.group.v1.ThresholdDecisionPolicy', threshold: '2' },
    policy_metadata: '',
    policy_created_at: T0,
    ...over,
  })

  const create = (members: unknown[]) => msg('/verana.co.v1.MsgCreateCorporation', { signer: CREATOR, members })
  const createdEvent = chainEvent(
    'create_corporation',
    { corporation_id: '4', policy_address: POLICY, module: 'co' },
    { module: 'co' }
  )
  const groupEvent = (type: string, attrs: Record<string, string> = {}) =>
    chainEvent(`cosmos.group.v1.${type}`, attrs, { module: 'group' })

  test('GROUP of a create batch is linked to the corporation of the batch before the policy map has it', async () => {
    const event = groupEvent('EventCreateGroup', { group_id: '"5"' })
    const item = await write({
      def: GROUP,
      id: 5,
      fields: group(),
      height: 10,
      msg: create([
        { address: M1, weight: '1' },
        { address: M2, weight: '2' },
      ]),
      events: [event, createdEvent],
      event,
    })
    expect(await routeOf(item.id)).toMatchObject({
      corporation_ids: ['4'],
      corp_all: true,
      network: false,
      accounts: [CREATOR, M1, M2].sort(),
    })
  })

  test('GROUP of an anchored corporation group and of the council', async () => {
    await t.db.transaction(async (trx) => {
      await setPolicy(trx, { policyAddress: POLICY, groupId: 5, corporationId: 4, height: 10 })
      await setPolicy(trx, { policyAddress: COUNCIL, groupId: 1, council: true, height: 1 })
    })
    const update = msg('/cosmos.group.v1.MsgUpdateGroupMembers', {
      admin: POLICY,
      group_id: BigInt(5),
      member_updates: [
        { address: NEWBIE, weight: '1' },
        { address: GONE, weight: '0' },
      ],
    })
    const corpGroup = await write({ def: GROUP, id: 5, fields: group(), height: 10 })
    expect((await routeOf(corpGroup.id)).corporation_ids).toEqual(['4'])
    const changed = await write({
      def: GROUP,
      id: 5,
      fields: { version: 2 },
      height: 20,
      msg: update,
      event: groupEvent('EventUpdateGroup', { group_id: '"5"' }),
    })
    expect((await routeOf(changed.id)).accounts).toEqual([POLICY, GONE, NEWBIE].sort())
    const council = await write({
      def: GROUP,
      id: 1,
      fields: group({ group_id: 1, policy_address: COUNCIL }),
      height: 1,
    })
    expect(await routeOf(council.id)).toMatchObject({ corporation_ids: [], corp_all: false, network: true })
  })

  test('a leaver is the account of an EventLeaveGroup item and a genesis item names the seeded members', async () => {
    await t.db.transaction((trx) => setPolicy(trx, { policyAddress: POLICY, groupId: 5, corporationId: 4, height: 1 }))
    const left = await write({
      def: GROUP,
      id: 5,
      fields: group(),
      height: 10,
      msg: msg('/cosmos.group.v1.MsgLeaveGroup', { address: LEAVER, group_id: BigInt(5) }),
      event: groupEvent('EventLeaveGroup', { group_id: '"5"', address: `"${LEAVER}"` }),
    })
    expect((await routeOf(left.id)).accounts).toEqual([LEAVER])
    await t.db.transaction(async (trx) => {
      await putMember(trx, { groupId: 6, address: SEED1, weight: '1', metadata: '', addedAt: T0, height: 1 })
      await putMember(trx, { groupId: 6, address: SEED2, weight: '1', metadata: '', addedAt: T0, height: 1 })
    })
    const seeded = await write({
      def: GROUP,
      id: 6,
      fields: group({ group_id: 6, policy_address: OTHER }),
      height: 1,
      genesis: true,
    })
    expect(seeded.origin).toBe('GENESIS')
    expect((await routeOf(seeded.id)).accounts).toEqual([SEED1, SEED2].sort())
  })

  test('GROUP_PROPOSAL follows the policy: corporation group or council', async () => {
    await t.db.transaction(async (trx) => {
      await setPolicy(trx, { policyAddress: POLICY, groupId: 5, corporationId: 4, height: 1 })
      await setPolicy(trx, { policyAddress: COUNCIL, groupId: 1, council: true, height: 1 })
    })
    const proposal = (policy: string): Fields => ({
      id: 11,
      group_policy_address: policy,
      metadata: '',
      proposers: ['verana1p'],
      submit_time: T0,
      group_version: 2,
      group_policy_version: 2,
      status: 'PROPOSAL_STATUS_SUBMITTED',
      final_tally_result: { yes_count: '0', abstain_count: '0', no_count: '0', no_with_veto_count: '0' },
      voting_period_end: T0 + 30n * SEC,
      executor_result: 'PROPOSAL_EXECUTOR_RESULT_NOT_RUN',
      messages: [],
      title: 't',
      summary: 's',
      modified_at: T0,
    })
    const vote = msg('/cosmos.group.v1.MsgVote', {
      proposal_id: BigInt(11),
      voter: VOTER,
      option: 'VOTE_OPTION_YES',
    })
    const mine = await write({ def: GROUP_PROPOSAL, id: 11, fields: proposal(POLICY), height: 10, msg: vote })
    expect(await routeOf(mine.id)).toMatchObject({
      corporation_ids: ['4'],
      corp_all: true,
      network: false,
      accounts: [VOTER],
    })
    expect(mine.changes).not.toHaveProperty('modified')
    const council = await write({ def: GROUP_PROPOSAL, id: 12, fields: { ...proposal(COUNCIL), id: 12 }, height: 10 })
    expect(await routeOf(council.id)).toMatchObject({ corporation_ids: [], corp_all: false, network: true })
  })

  test('VALIDATOR is network scope with no account (S7); a seat that ended lets the account take a new one', async () => {
    const seat = (over: Fields = {}): Fields => ({
      valoper: 'veranavaloper1x',
      consensus_address: null,
      status: 'SEATED',
      jailed: false,
      tokens: { denom: 'uvna', amount: '1000000' },
      added_at: timeAt(10),
      added_height: 10,
      add_proposal_id: 7,
      ...over,
    })
    const first = await t.db.transaction(async (trx) => {
      const id = await t.store.newEntry(trx, VALIDATOR, 'verana1val')
      const source = handlerCtx(
        t,
        trx,
        10,
        timeAt(10),
        txBatch(null),
        chainEvent('add_validator', {}, { module: 'poa' })
      )
      await t.items.emit(source, VALIDATOR, id, 'verana1val', seat())
      await t.store.write(trx, VALIDATOR, id, 10, seat())
      await t.items.flush(trx)
      return id
    })
    expect(first).toBe(1)
    const item = await t.db('activity_items').first()
    expect(item).toMatchObject({ entity_type: 'VALIDATOR', entity_key: 'verana1val', network: true, vs_ids: [] })
    expect(item.accounts).toEqual([])
    await expect(t.db.transaction((trx) => t.store.newEntry(trx, VALIDATOR, 'verana1val'))).rejects.toThrow(/is live/)
    await t.db.transaction((trx) => t.store.write(trx, VALIDATOR, first, 30, { status: 'UNBONDED', deleted: true }))
    const second = await t.db.transaction((trx) => t.store.newEntry(trx, VALIDATOR, 'verana1val'))
    expect(second).toBe(2)
    const all = await t.store.list(t.db, VALIDATOR, { includeDeleted: true }, 40, { limit: 10 })
    expect(all.map((v) => [v.entryId, v.key, v.fields.status])).toEqual([[1, 'verana1val', 'UNBONDED']])
  })
})

describe('group members', () => {
  const put = (groupId: number, address: string, height: number, weight = '1') =>
    t.db.transaction((trx) =>
      putMember(trx, { groupId, address, weight, metadata: '', addedAt: timeAt(height), height })
    )

  test('members at a height, a change of weight and a removal are versions', async () => {
    await put(5, 'verana1a', 10)
    await put(5, 'verana1b', 10, '2')
    await put(5, 'verana1a', 20, '3')
    await t.db.transaction((trx) => dropMember(trx, 5, 'verana1b', 30))
    const at = async (h: number) => (await membersAt(t.db, 5, h)).map((m) => `${m.address}=${m.weight}`)
    expect(await at(9)).toEqual([])
    expect(await at(10)).toEqual(['verana1a=1', 'verana1b=2'])
    expect(await at(25)).toEqual(['verana1a=3', 'verana1b=2'])
    expect(await at(30)).toEqual(['verana1a=3'])
  })

  test('a write in the block of the open row rewrites it, a removal in that block leaves none', async () => {
    await put(5, 'verana1a', 10)
    await put(5, 'verana1a', 10, '4')
    expect(await t.db('group_members').count({ n: '*' }).first()).toEqual({ n: '1' })
    expect((await membersAt(t.db, 5, 10))[0].weight).toBe('4')
    expect(await t.db.transaction((trx) => dropMember(trx, 5, 'verana1a', 10))).toBe(true)
    expect(await t.db('group_members').count({ n: '*' }).first()).toEqual({ n: '0' })
    expect(await t.db.transaction((trx) => dropMember(trx, 5, 'verana1a', 11))).toBe(false)
  })

  test('a member who left and came back is two rows', async () => {
    await put(5, 'verana1a', 10)
    await t.db.transaction((trx) => dropMember(trx, 5, 'verana1a', 20))
    await put(5, 'verana1a', 30, '2')
    await put(6, 'verana1a', 30)
    expect(await t.db('group_members').where({ group_id: '5', address: 'verana1a' })).toHaveLength(2)
    expect((await membersAt(t.db, 5, 25)).map((m) => m.address)).toEqual([])
    expect((await membersAt(t.db, 5, 30)).map((m) => [m.address, m.weight])).toEqual([['verana1a', '2']])
  })
})

describe('identifier history rows', () => {
  test('rows in the order of the history, one open row per entry and the rows of a block', async () => {
    await t.db.transaction(async (trx) => {
      await openVidRow(trx, { vsId: 2, vid: 'did:two', at: timeAt(5), height: 5 })
      await openVidRow(trx, { vsId: 1, vid: 'did:one', at: timeAt(5), height: 5 })
      const closed = await closeVidRow(trx, { vsId: 1, at: timeAt(9), height: 9, transitionUntil: timeAt(9) })
      expect(closed).toBe(2)
      await openVidRow(trx, { vsId: 1, vid: 'did:one', at: timeAt(9), height: 9 })
    })
    const history = await vidRowsOf(t.db, 1, 100)
    expect(history.map((r) => [r.vid, r.acquiredHeight, r.replacedHeight])).toEqual([
      ['did:one', 5, 9],
      ['did:one', 9, null],
    ])
    expect(history[0].transitionUntil).toBe(history[0].replacedAt)
    expect((await vidRowsOf(t.db, 1, 8)).length).toBe(1)
    // the row closed with no window does not match at that block
    expect(await vidRefsOfBlock(t.db, 1, 9)).toEqual([3])
    expect(await vidRefsOfBlock(t.db, 1, 7)).toEqual([])
    expect(
      await t.db.transaction((trx) => closeVidRow(trx, { vsId: 9, at: 1n, height: 1, transitionUntil: 1n }))
    ).toBeNull()
  })
})
