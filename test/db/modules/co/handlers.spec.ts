import { toBech32 } from '@cosmjs/encoding'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { corporationOf, policyAt, setPolicy } from '../../../../src/core/store/policy_map'
import type { ChainEvent, DecodedMsg } from '../../../../src/core/types'
import { createCorporation } from '../../../../src/modules/co/create'
import { updateCorporation } from '../../../../src/modules/co/update'
import { vidRowsOf } from '../../../../src/modules/vs/vid_history'
import { chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from '../../core/harness'

let t: TestDb

const SEC = 1000000000n
const T0 = 1764597200n * SEC
const NOW = BigInt(Date.parse('2025-12-01T13:53:25Z')) * 1000000n
const timeAt = (height: number): bigint => T0 + BigInt(height) * SEC + 123456789n
const addr = (n: number): string => toBech32('verana', new Uint8Array(20).fill(n))
const POLICY = addr(1)
const CREATOR = addr(2)
const VS_ACC = addr(3)
const OTHER_POLICY = addr(4)

beforeEach(async () => {
  t = await openTestDb({ corporationOf }, [])
})
afterEach(async () => {
  await t.close()
})

const createMsg = (over: Record<string, unknown> = {}): DecodedMsg => ({
  typeUrl: '/verana.co.v1.MsgCreateCorporation',
  value: {
    signer: CREATOR,
    members: [{ address: CREATOR, weight: '1', metadata: '' }],
    language: 'fr-CA',
    docUrl: 'https://example.com/gf.pdf',
    docDigestSri: 'sha384-abc',
    vid: 'did:example:a',
    ngfVersion: 1,
    ...over,
  },
  inner: null,
})

const groupEvents = (groupId: string): ChainEvent[] => [
  chainEvent('cosmos.group.v1.EventCreateGroup', { group_id: `"${groupId}"` }, { module: 'group', seq: 0 }),
  chainEvent('cosmos.group.v1.EventCreateGroupPolicy', { address: `"${POLICY}"` }, { module: 'group', seq: 1 }),
]

const createEvent = (over: Record<string, string> = {}): ChainEvent =>
  chainEvent(
    'create_corporation',
    {
      corporation_id: '4',
      policy_address: POLICY,
      accepted_ngf_version: '1',
      vs_id: '7',
      vid: 'did:example:a',
      gfv_id: '9',
      gfd_id: '11',
      creation_fee: '5000000',
      now: '2025-12-01T13:53:25Z',
      ...over,
    },
    { module: 'co', seq: 2 }
  )

async function create(opts: {
  height?: number
  msg?: DecodedMsg
  event?: ChainEvent
  before?: ChainEvent[]
  batch?: Parameters<typeof txBatch>[1]
}) {
  const height = opts.height ?? 10
  const event = opts.event ?? createEvent()
  const msg = opts.msg ?? createMsg()
  const events = [...(opts.before ?? groupEvents('5')), event]
  await t.db.transaction(async (trx) => {
    const ctx = handlerCtx(
      t,
      trx,
      height,
      timeAt(height),
      txBatch(msg, { signer: CREATOR, events, ...opts.batch }),
      event
    )
    await createCorporation(ctx)
    await t.items.flush(trx)
  })
}

const itemsOf = (type: string) => t.db('activity_items').where('entity_type', type).orderBy('id')

describe('create_corporation', () => {
  test('C1 C2 C12 the corporation, its own entry, version 1 and its document', async () => {
    await create({})
    const corp = await t.db('corporation_v').where('entry_id', '4').first()
    expect(corp).toMatchObject({
      id: '4',
      policy_address: POLICY,
      created: NOW.toString(),
      language: 'fr-CA',
      vs_id: '7',
      active_version: 1,
      sponsor_corporation_id: null,
      accepted_ngf_version: 1,
      acceptance_deadline: null,
      modified: timeAt(10).toString(),
    })
    expect(await t.db('verifiable_service_v').where('entry_id', '7').first()).toMatchObject({
      corporation_id: '4',
      vid: 'did:example:a',
      vs_account: '',
      msg_types: [],
      spend_limit: [],
      fee_spend_limit: [],
      period: null,
    })
    expect(await t.db('governance_framework_version_v').where('entry_id', '9').first()).toMatchObject({
      corporation_id: '4',
      ecosystem_id: null,
      version: 1,
      active_since: (timeAt(10) - (timeAt(10) % SEC)).toString(),
      acceptance_deadline: null,
    })
    expect(await t.db('governance_framework_document_v').where('entry_id', '11').first()).toMatchObject({
      gfv_id: '9',
      language: 'fr-CA',
      url: 'https://example.com/gf.pdf',
      digest_sri: 'sha384-abc',
    })
  })

  test('the policy address is stored in lower case', async () => {
    await create({ event: createEvent({ policy_address: POLICY.toUpperCase() }) })
    expect(await t.db('corporation_v').where('entry_id', '4').first('policy_address')).toEqual({
      policy_address: POLICY,
    })
  })

  test('C5 C6 the policy is mapped to the group of the batch and anchored by the corporation', async () => {
    await create({ height: 10 })
    expect(await policyAt(t.db, POLICY, 10)).toMatchObject({ groupId: 5, corporationId: 4, anchoredHeight: 10 })
    expect(await policyAt(t.db, POLICY, 9)).toBeNull()
    expect(await corporationOf(t.db, POLICY, 10)).toBe('4')
  })

  test('A4 the group of a policy a group event already recorded is kept and anchored', async () => {
    await t.db.transaction((trx) => setPolicy(trx, { policyAddress: POLICY, groupId: 5, height: 10 }))
    await create({ height: 10 })
    expect(await policyAt(t.db, POLICY, 10)).toMatchObject({ groupId: 5, corporationId: 4 })
  })

  test('A15 the items carry the full state of each entity, in the order of the digest', async () => {
    await create({})
    const all = await t.db('activity_items').orderBy('id')
    expect(all.map((i) => [i.entity_type, i.entity_key])).toEqual([
      ['CORPORATION', '4'],
      ['VERIFIABLE_SERVICE', '7'],
      ['GOVERNANCE_FRAMEWORK_VERSION', '9'],
      ['GOVERNANCE_FRAMEWORK_DOCUMENT', '11'],
    ])
    const [corp] = await itemsOf('CORPORATION')
    expect(corp).toMatchObject({
      origin: 'TX',
      event_module: 'co',
      event_type: 'create_corporation',
      msg: 'MsgCreateCorporation',
      signer: CREATOR,
      corporation_id: null,
      previous: {},
    })
    expect(corp.changes).toEqual({
      id: '4',
      policy_address: POLICY,
      created: '2025-12-01T13:53:25Z',
      language: 'fr-CA',
      vs_id: '7',
      active_version: 1,
      sponsor_corporation_id: null,
      accepted_ngf_version: 1,
      acceptance_deadline: null,
      creation_fee: { denom: 'uvna', amount: '5000000' },
      modified: '2025-12-01T13:53:30.123456789Z',
    })
    expect(corp.attributes).toMatchObject({ corporation_id: '4', creation_fee: '5000000', now: '2025-12-01T13:53:25Z' })
  })

  test('routing: the corporation, its entries, the version and the document are linked to it', async () => {
    await create({})
    const route = (r: Record<string, unknown>) => ({
      vs_ids: r.vs_ids,
      corporation_ids: r.corporation_ids,
      corp_all: r.corp_all,
      vid_refs: r.vid_refs,
      network: r.network,
    })
    const all = await t.db('activity_items').orderBy('id')
    expect(all.map(route)).toEqual([
      { vs_ids: ['7'], corporation_ids: ['4'], corp_all: true, vid_refs: [], network: false },
      { vs_ids: ['7'], corporation_ids: ['4'], corp_all: false, vid_refs: ['1'], network: false },
      { vs_ids: ['7'], corporation_ids: ['4'], corp_all: true, vid_refs: [], network: false },
      { vs_ids: ['7'], corporation_ids: ['4'], corp_all: true, vid_refs: [], network: false },
    ])
    expect(all[0].accounts).toContain(CREATOR)
  })

  test('I2 the own entry opens its identifier row at now', async () => {
    await create({})
    const rows = await vidRowsOf(t.db, 7, 10)
    expect(rows).toHaveLength(1)
    expect(rows[0]).toMatchObject({ vid: 'did:example:a', acquiredHeight: 10, replacedAt: null })
    expect(rows[0].acquiredAt).toBe(NOW)
  })

  test('V4 an event vs_account and the budget terms of the message give the entry its configuration', async () => {
    await create({
      event: createEvent({ vs_account: VS_ACC }),
      msg: createMsg({
        vsAccountMsgTypes: ['MSG_TYPE_REGISTER_VERIFIABLE_SERVICE', 'MSG_TYPE_UPDATE_VERIFIABLE_SERVICE'],
        vsAccountSpendLimit: [{ denom: 'uvna', amount: '300' }],
        vsAccountFeeSpendLimit: [
          { denom: 'uvna', amount: '30' },
          { denom: 'uatom', amount: '5' },
          { denom: 'uzero', amount: '0' },
        ],
        vsAccountPeriod: '3600s',
      }),
    })
    expect(await t.db('verifiable_service_v').where('entry_id', '7').first()).toMatchObject({
      vs_account: VS_ACC,
      msg_types: ['MSG_TYPE_REGISTER_VERIFIABLE_SERVICE', 'MSG_TYPE_UPDATE_VERIFIABLE_SERVICE'],
      spend_limit: [{ denom: 'uvna', amount: '300' }],
      fee_spend_limit: [
        { denom: 'uatom', amount: '5' },
        { denom: 'uvna', amount: '30' },
      ],
      period: '3600',
    })
  })

  test('V3 the terms are dropped when the message names no message type', async () => {
    await create({
      msg: createMsg({
        vsAccountSpendLimit: [{ denom: 'uvna', amount: '300' }],
        vsAccountFeeSpendLimit: [{ denom: 'uvna', amount: '30' }],
        vsAccountPeriod: '9s',
      }),
    })
    expect(await t.db('verifiable_service_v').where('entry_id', '7').first()).toMatchObject({
      msg_types: [],
      spend_limit: [],
      fee_spend_limit: [],
      period: null,
    })
  })

  test('a proposal creates the corporation of the executing policy as the acting corporation', async () => {
    await create({
      height: 5,
      event: createEvent({ corporation_id: '1', vs_id: '1', gfv_id: '1', gfd_id: '1', policy_address: OTHER_POLICY }),
      before: [chainEvent('cosmos.group.v1.EventCreateGroup', { group_id: '"2"' }, { module: 'group', seq: 0 })],
    })
    await create({
      height: 10,
      batch: { origin: 'PROPOSAL', proposalId: '3', signer: OTHER_POLICY },
      msg: createMsg({ signer: OTHER_POLICY }),
    })
    const [item] = await itemsOf('CORPORATION').where('entity_key', '4')
    expect(item).toMatchObject({ origin: 'PROPOSAL', proposal_id: '3', corporation_id: '1' })
  })

  test('without an identifier the event has no vs_id and vid: no entry, vs_id null, the fee stored', async () => {
    const { vs_id: _vs, vid: _vid, ...attrs } = createEvent({ creation_fee: '0' }).attrs
    await create({
      event: chainEvent('create_corporation', attrs, { module: 'co', seq: 2 }),
      msg: createMsg({ vid: '' }),
    })
    const [corp] = await itemsOf('CORPORATION')
    expect(corp.changes).toMatchObject({ vs_id: null, creation_fee: { denom: 'uvna', amount: '0' } })
    expect(corp.vs_ids).toEqual([])
    expect(await t.db('verifiable_service_v')).toEqual([])
    expect(await t.db('vid_history')).toEqual([])
    expect(await itemsOf('VERIFIABLE_SERVICE')).toEqual([])
    expect(await itemsOf('GOVERNANCE_FRAMEWORK_VERSION')).toHaveLength(1)
  })

  test('an event without a group before it is refused', async () => {
    await expect(create({ before: [] })).rejects.toThrow(/EventCreateGroup/)
  })

  test('an event without its attributes is refused', async () => {
    const { gfd_id: _omitted, ...attrs } = createEvent().attrs
    const event = chainEvent('create_corporation', attrs, { module: 'co', seq: 2 })
    await expect(create({ event })).rejects.toThrow(/gfd_id/)
  })
})

describe('update_corporation', () => {
  async function update(height: number, attrs: Record<string, string>, over: Parameters<typeof txBatch>[1] = {}) {
    const event = chainEvent('update_corporation', { corporation_id: '4', ...attrs }, { module: 'co' })
    const msg: DecodedMsg = {
      typeUrl: '/verana.co.v1.MsgUpdateCorporation',
      value: { corporation: POLICY, signer: CREATOR, vsId: attrs.vs_id },
      inner: null,
    }
    await t.db.transaction(async (trx) => {
      await updateCorporation(
        handlerCtx(t, trx, height, timeAt(height), txBatch(msg, { signer: CREATOR, events: [event], ...over }), event)
      )
      await t.items.flush(trx)
    })
  }

  test('C3 only vs_id changes: item, versions, routing and no identifier window', async () => {
    await create({})
    await update(20, { former_vs_id: '7', vs_id: '8' })
    const versions = await t.db('corporation_v').where('entry_id', '4').orderBy('valid_from')
    expect(versions.map((v) => [v.valid_from, v.valid_to, v.vs_id, v.modified])).toEqual([
      ['10', '20', '7', timeAt(10).toString()],
      ['20', null, '8', timeAt(20).toString()],
    ])
    expect(versions[1]).toMatchObject({ policy_address: POLICY, language: 'fr-CA', created: versions[0].created })
    const item = (await itemsOf('CORPORATION')).at(-1)
    expect(item).toMatchObject({ event_type: 'update_corporation', corporation_id: '4', signer: CREATOR })
    expect(item.changes).toEqual({ vs_id: '8', modified: '2025-12-01T13:53:40.123456789Z' })
    expect(item.previous).toEqual({ vs_id: '7', modified: '2025-12-01T13:53:30.123456789Z' })
    expect(item.vs_ids).toEqual(['7', '8'])
    expect(item.corp_all).toBe(true)
    expect(await t.db('vid_history')).toHaveLength(1)
  })

  test('A2 the acting corporation of a delegate that names the policy is the corporation', async () => {
    await create({})
    await update(20, { former_vs_id: '7', vs_id: '8' })
    expect((await itemsOf('CORPORATION')).at(-1).corporation_id).toBe('4')
  })

  test('a corporation created without an identifier takes its first entry', async () => {
    const { vs_id: _vs, vid: _vid, ...attrs } = createEvent().attrs
    await create({ event: chainEvent('create_corporation', attrs, { module: 'co', seq: 2 }) })
    await update(20, { vs_id: '8' })
    const item = (await itemsOf('CORPORATION')).at(-1)
    expect(item.changes).toMatchObject({ vs_id: '8' })
    expect(item.previous).toMatchObject({ vs_id: null })
    expect(item.vs_ids).toEqual(['8'])
  })

  test('a corporation that is not indexed is refused', async () => {
    await expect(update(20, { former_vs_id: '7', vs_id: '8' })).rejects.toThrow(/not indexed/)
  })
})
