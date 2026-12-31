import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { corporationOf } from '../../../../src/core/store/policy_map'
import type { ChainEvent, DecodedMsg, Handler, Trx } from '../../../../src/core/types'
import { archiveEcosystem } from '../../../../src/modules/ec/archive'
import { createEcosystem } from '../../../../src/modules/ec/create'
import { updateEcosystem } from '../../../../src/modules/ec/update'
import { vsRowsOf } from '../../../../src/modules/ec/vs_history'
import { VERIFIABLE_SERVICE } from '../../../../src/modules/vs/entities'
import { chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from '../../core/harness'

let t: TestDb

const SEC = 1000000000n
const T0 = 1764597200n * SEC
const timeAt = (height: number): bigint => T0 + BigInt(height) * SEC + 123456789n
const iso = (ns: bigint): string => new Date(Number(ns / 1000000n)).toISOString().replace('.000Z', 'Z')
const nowOf = (height: number): string => iso(timeAt(height) - (timeAt(height) % SEC))

beforeEach(async () => {
  t = await openTestDb({ corporationOf })
  await t.db.transaction(async (trx) => {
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
  })
})
afterEach(async () => {
  await t.close()
})

const createMsg = (over: Record<string, unknown> = {}): DecodedMsg => ({
  typeUrl: '/verana.ec.v1.MsgCreateEcosystem',
  value: { vsId: 7n, language: 'fr', docUrl: 'https://example.com/gf.pdf', docDigestSri: 'sha384-abc', ...over },
  inner: null,
})

const createEvent = (over: Record<string, string> = {}): ChainEvent =>
  chainEvent(
    'create_ecosystem',
    { ecosystem_id: '3', gfv_id: '10', gfd_id: '11', creation_fee: '3000000', now: nowOf(10), ...over },
    { module: 'ec' }
  )

async function run(
  handler: Handler,
  height: number,
  msg: DecodedMsg,
  event: ChainEvent,
  over: Parameters<typeof txBatch>[1] = {}
) {
  await t.db.transaction(async (trx: Trx) => {
    const ctx = handlerCtx(t, trx, height, timeAt(height), txBatch(msg, { events: [event], ...over }), event)
    await handler(ctx)
    await t.items.flush(trx)
  })
}

const create = (height = 10, msg = createMsg(), event = createEvent(), over = {}) =>
  run(createEcosystem, height, msg, event, over)

const updateEvent = (over: Record<string, string> = {}): ChainEvent =>
  chainEvent(
    'update_ecosystem',
    {
      ecosystem_id: '3',
      former_vs_id: '7',
      vs_id: '8',
      transition_until: nowOf(20),
      now: nowOf(20),
      ...over,
    },
    { module: 'ec' }
  )
const update = (height = 20, event = updateEvent(), over = {}) =>
  run(
    updateEcosystem,
    height,
    { typeUrl: '/verana.ec.v1.MsgUpdateEcosystem', value: { id: 3n, vsId: 8n }, inner: null },
    event,
    over
  )

const archive = (height: number, archived: boolean, over = {}) =>
  run(
    archiveEcosystem,
    height,
    {
      typeUrl: '/verana.ec.v1.MsgArchiveEcosystem',
      value: { id: 3n, ...(archived ? { archive: true } : {}) },
      inner: null,
    },
    chainEvent('archive_ecosystem', { ecosystem_id: '3' }, { module: 'ec' }),
    over
  )

const items = (type?: string) =>
  t
    .db('activity_items')
    .where((b) => (type ? b.where('entity_type', type) : b))
    .orderBy('id')

describe('create_ecosystem', () => {
  test('E1 E3 E10 the ecosystem has vs_id and language from the message, the creation fee and the event time', async () => {
    await create()
    expect(await t.db('ecosystem_v').where('entry_id', '3').first()).toMatchObject({
      id: '3',
      vs_id: '7',
      language: 'fr',
      created: String(BigInt(Date.parse(nowOf(10))) * 1000000n),
      archived: false,
      active_version: 1,
      acceptance_deadline: null,
      archived_at: null,
      creation_fee: { denom: 'uvna', amount: '3000000' },
      modified: timeAt(10).toString(),
    })
  })

  test('E10 a zero creation fee is kept and an absent one is null', async () => {
    await create(10, createMsg(), createEvent({ creation_fee: '0' }))
    expect((await t.db('ecosystem_v').where('entry_id', '3').first()).creation_fee).toEqual({
      denom: 'uvna',
      amount: '0',
    })
    const bare = chainEvent(
      'create_ecosystem',
      { ecosystem_id: '4', gfv_id: '12', gfd_id: '13', now: nowOf(11) },
      { module: 'ec' }
    )
    await create(11, createMsg(), bare)
    expect((await t.db('ecosystem_v').where('entry_id', '4').first()).creation_fee).toBeNull()
  })

  test('E14 the first identifier row opens at the event time and height', async () => {
    await create()
    const [row] = await vsRowsOf(t.db, [3], 10)
    expect(row).toMatchObject({ vsId: 7, fromHeight: 10, until: null, untilHeight: null, transitionUntil: null })
    expect(row.from).toBe(BigInt(Date.parse(nowOf(10))) * 1000000n)
  })

  test('E3 E19 the same batch creates version 1 and its document, after the ecosystem item', async () => {
    await create()
    expect(await t.db('governance_framework_version_v').where('entry_id', '10').first()).toMatchObject({
      ecosystem_id: '3',
      corporation_id: null,
      version: 1,
      acceptance_deadline: null,
      active_since: String(BigInt(Date.parse(nowOf(10))) * 1000000n),
    })
    expect(await t.db('governance_framework_document_v').where('entry_id', '11').first()).toMatchObject({
      gfv_id: '10',
      language: 'fr',
      url: 'https://example.com/gf.pdf',
      digest_sri: 'sha384-abc',
    })
    expect((await items()).map((i) => [i.entity_type, i.entity_key, i.previous])).toEqual([
      ['ECOSYSTEM', '3', {}],
      ['GOVERNANCE_FRAMEWORK_VERSION', '10', {}],
      ['GOVERNANCE_FRAMEWORK_DOCUMENT', '11', {}],
    ])
  })

  test('E19 E22 the items link the entry and its owner and carry the stored state', async () => {
    await create()
    const [eco, gfv, gfd] = await items()
    expect(eco.changes).toMatchObject({
      id: '3',
      vs_id: '7',
      language: 'fr',
      archived: false,
      active_version: 1,
      acceptance_deadline: null,
      archived_at: null,
      creation_fee: { denom: 'uvna', amount: '3000000' },
    })
    for (const i of [eco, gfv, gfd]) {
      expect(i.vs_ids).toEqual(['7'])
      expect(i.corporation_ids).toEqual(['4'])
      expect(i).toMatchObject({ origin: 'TX', msg: 'MsgCreateEcosystem', event_type: 'create_ecosystem' })
    }
  })

  test('E11 the funding account stays an attribute of the item', async () => {
    await create(10, createMsg(), createEvent({ funding_account: 'verana1abc' }))
    expect((await items('ECOSYSTEM'))[0].attributes).toMatchObject({ funding_account: 'verana1abc' })
  })

  test('a batch without a message is an error', async () => {
    await expect(
      t.db.transaction(async (trx) => {
        const event = createEvent()
        await createEcosystem(handlerCtx(t, trx, 10, timeAt(10), txBatch(null, { events: [event] }), event))
      })
    ).rejects.toThrow(/message is not available/)
  })

  test('a batch without a message reads the proto JSON of the event msg attribute', async () => {
    const msg = JSON.stringify({
      vs_id: '7',
      language: 'fr',
      doc_url: 'https://example.com/gf.pdf',
      doc_digest_sri: 's',
    })
    await t.db.transaction(async (trx) => {
      const event = createEvent({ msg })
      await createEcosystem(handlerCtx(t, trx, 10, timeAt(10), txBatch(null, { events: [event] }), event))
      await t.items.flush(trx)
    })
    expect(await t.db('ecosystem_v').where('entry_id', 3).whereNull('valid_to').first()).toMatchObject({
      vs_id: '7',
      language: 'fr',
    })
  })
})

describe('update_ecosystem', () => {
  beforeEach(async () => {
    await create()
  })

  test('E4 E20 vs_id changes; the item has vs_id and modified, previous the old ones, both entries linked', async () => {
    await update()
    expect(await t.db('ecosystem_v').where('entry_id', '3').whereNull('valid_to').first()).toMatchObject({
      vs_id: '8',
      modified: timeAt(20).toString(),
    })
    const [item] = await items('ECOSYSTEM').where('event_type', 'update_ecosystem')
    expect(Object.keys(item.changes).sort()).toEqual(['ecosystem_vs_history', 'modified', 'vs_id'])
    expect(item.changes.vs_id).toBe('8')
    expect(item.previous).toMatchObject({ vs_id: '7' })
    expect(item.vs_ids).toEqual(['7', '8'])
    expect(item.corporation_ids).toEqual(['4'])
  })

  test('each update item carries the whole identifier history, before and after', async () => {
    await update()
    await update(30, updateEvent({ former_vs_id: '8', vs_id: '7', now: nowOf(30), transition_until: nowOf(130) }))
    const [first, second] = await items('ECOSYSTEM').where('event_type', 'update_ecosystem')
    const ids = (history: { vs_id: string }[]) => history.map((r) => r.vs_id)
    expect(ids(first.previous.ecosystem_vs_history)).toEqual(['7'])
    expect(ids(first.changes.ecosystem_vs_history)).toEqual(['7', '8'])
    expect(second.previous.ecosystem_vs_history).toEqual(first.changes.ecosystem_vs_history)
    expect(ids(second.changes.ecosystem_vs_history)).toEqual(['7', '8', '7'])
    const [, moved, open] = second.changes.ecosystem_vs_history
    expect(moved).toMatchObject({ until: nowOf(30), transition_until: nowOf(130) })
    expect(open).toMatchObject({ from: nowOf(30), until: null, transition_until: null })
  })

  test('E4 the open row closes with the window and a new one opens', async () => {
    await update(20, updateEvent({ transition_until: nowOf(120) }))
    const rows = await vsRowsOf(t.db, [3], 20)
    expect(rows.map((r) => [r.vsId, r.fromHeight, r.untilHeight])).toEqual([
      [7, 10, 20],
      [8, 20, null],
    ])
    expect(rows[0].until).toBe(BigInt(Date.parse(nowOf(20))) * 1000000n)
    expect(rows[0].transitionUntil).toBe(BigInt(Date.parse(nowOf(120))) * 1000000n)
    expect(rows[1].transitionUntil).toBeNull()
  })

  test('A32 a transition of 0 stores a window ending at the move', async () => {
    await update()
    const [first] = await vsRowsOf(t.db, [3], 20)
    expect(first.transitionUntil).toBe(first.until)
  })

  test('E14 a move back to an earlier entry opens a new row for it', async () => {
    await update()
    await update(30, updateEvent({ former_vs_id: '8', vs_id: '7', now: nowOf(30), transition_until: nowOf(30) }))
    expect((await vsRowsOf(t.db, [3], 30)).map((r) => r.vsId)).toEqual([7, 8, 7])
  })

  test('an update of an ecosystem that is not indexed is an error', async () => {
    await expect(update(20, updateEvent({ ecosystem_id: '99' }))).rejects.toThrow(/not indexed/)
  })
})

describe('archive_ecosystem', () => {
  beforeEach(async () => {
    await create()
  })

  test('E5 E6 E21 archived follows the message and archived_at is the block time; an unarchive clears it', async () => {
    await archive(30, true)
    expect(await t.db('ecosystem_v').where('entry_id', '3').whereNull('valid_to').first()).toMatchObject({
      archived: true,
      archived_at: timeAt(30).toString(),
    })
    await archive(31, false)
    expect(await t.db('ecosystem_v').where('entry_id', '3').whereNull('valid_to').first()).toMatchObject({
      archived: false,
      archived_at: null,
    })
    const [a, b] = await items('ECOSYSTEM').where('event_type', 'archive_ecosystem')
    expect(Object.keys(a.changes).sort()).toEqual(['archived', 'archived_at', 'modified'])
    expect(a.previous).toMatchObject({ archived: false, archived_at: null })
    expect(b.changes).toMatchObject({ archived: false, archived_at: null })
    expect(b.previous).toMatchObject({ archived: true })
    expect(b.previous.archived_at).not.toBeNull()
  })

  test('the proposal path reads the direction from the message JSON', async () => {
    await run(
      archiveEcosystem,
      30,
      { typeUrl: '/verana.ec.v1.MsgArchiveEcosystem', value: { id: '3', archive: 'true' }, inner: null },
      chainEvent('archive_ecosystem', { ecosystem_id: '3' }, { module: 'ec' })
    )
    expect((await t.db('ecosystem_v').where('entry_id', '3').whereNull('valid_to').first()).archived).toBe(true)
  })

  test('an archive of an ecosystem that is not indexed is an error', async () => {
    await expect(
      run(
        archiveEcosystem,
        30,
        { typeUrl: '/verana.ec.v1.MsgArchiveEcosystem', value: { id: 99n, archive: true }, inner: null },
        chainEvent('archive_ecosystem', { ecosystem_id: '99' }, { module: 'ec' })
      )
    ).rejects.toThrow(/not indexed/)
  })
})
