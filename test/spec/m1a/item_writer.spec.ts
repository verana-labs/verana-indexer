import { afterAll, beforeEach, describe, expect, test } from '@jest/globals'
import type {
  ActivityItem,
  Batch,
  ChainEvent,
  DecodedBlock,
  EntityDef,
  Fields,
  ItemWriter,
  Routing,
  Store,
  Trx,
} from '../../../src/core/types'
import { batchOf, COMP, db, dropEntityTables, handlerCtx, KEEP, resetEntityTables } from './_db'
import { block, msg, POLICY, q, sdk, T, USER, vpr } from './_fixtures'
import { under } from './_stubs'

const BLOCK_TIME = 1_700_000_000_123_456_789n
const TX_HASH = 'AB'.repeat(32)
const SLASH_URL = '/verana.ac.v1.MsgSlashParticipationTrustDeposit'

let store: Store

beforeEach(async () => {
  await resetEntityTables()
  await db('activity_items').delete()
  store = await under.createStore(db)
})

afterAll(async () => {
  await dropEntityTables()
})

// a fresh writer inside one transaction, flushed and committed at the end
async function session<R>(fn: (trx: Trx, items: ItemWriter) => Promise<R>): Promise<R> {
  return db.transaction(async (trx) => {
    const items = await under.createItemWriter(trx, store)
    const out = await fn(trx, items)
    await items.flush(trx)
    return out
  })
}

interface EmitOpts {
  def?: EntityDef
  entry?: number
  key?: string
  changes?: Fields
  batch?: Batch
  event?: ChainEvent
  block?: DecodedBlock
  // an item with no event and no batch: genesis seeding or an expiry tick
  eventless?: 'GENESIS' | 'END_BLOCK'
}

const signedBatch = (over: Partial<Batch> = {}): Batch =>
  batchOf({
    origin: 'TX',
    txIndex: 0,
    txHash: TX_HASH,
    msgIndex: 0,
    msg: msg(T.slash, { corporation: 'c', signer: USER, vsId: 7n, schemaId: 3n, role: 1 }),
    signer: USER,
    ...over,
  })

const slashEvent = () =>
  vpr(
    'ac',
    'slash_participation_trust_deposit',
    {
      module: 'ac',
      msg_index: '0',
      mode: 'DeliverTx',
      msg: '{"x":1}',
      vs_id: '7',
      schema_id: '3',
      role: 'ISSUER',
    },
    0
  )

// an existing entry: the key row first, then its first version
const create = (def: EntityDef, key: string, height: number, fields: Fields) =>
  db.transaction(async (trx) => {
    const entry = await store.newEntry(trx, def, key)
    await store.write(trx, def, entry, height, fields)
  })

function emit(trx: Trx, items: ItemWriter, o: EmitOpts = {}): Promise<ActivityItem> {
  const def = o.def ?? COMP
  const blk = o.block ?? block({ height: 77, timeNs: BLOCK_TIME })
  const ctx = handlerCtx({
    trx,
    store,
    items,
    block: blk,
    batch: o.batch ?? signedBatch(),
    // handlers receive the event with its module set
    event: under.withModule(o.event ?? slashEvent()),
  })
  const source = o.eventless
    ? { ctx, origin: o.eventless, height: blk.height, timeNs: blk.timeNs, batch: null, event: null }
    : ctx
  return items.emit(source, def, o.entry ?? 1, o.key ?? '7/3', o.changes ?? { label: 'x' })
}

describe('ActivityItem fields of a signed message (L945-970)', () => {
  test('L945 the item takes height and time from the block, origin and hash from the batch', async () => {
    const item = await session((trx, items) => emit(trx, items))

    expect(item.height).toBe(77)
    expect(item.timeNs).toBe(BLOCK_TIME)
    expect(item.origin).toBe('TX')
    expect(item.txHash).toBe(TX_HASH)
    expect(item.msgIndex).toBe(0)
    expect(item.proposalId).toBeNull()
  })

  test('L956 msg is the short name of the message and msg_type_url its type URL', async () => {
    const item = await session((trx, items) => emit(trx, items))

    expect(item.msg).toBe('MsgSlashParticipationTrustDeposit')
    expect(item.msgTypeUrl).toBe(SLASH_URL)
  })

  test('L959 message is the decoded message in a JSON form', async () => {
    const item = await session((trx, items) => emit(trx, items))

    expect(item.message).not.toBeNull()
    expect(typeof item.message).toBe('object')
    expect(() => JSON.stringify(item.message)).not.toThrow()
  })

  test('L960 signer is the message signer', async () => {
    const item = await session((trx, items) => emit(trx, items))

    expect(item.signer).toBe(USER)
  })

  test('L962 event module and type are those of the event', async () => {
    const item = await session((trx, items) => emit(trx, items))

    expect(item.eventModule).toBe('ac')
    expect(item.eventType).toBe('slash_participation_trust_deposit')
  })

  test('L963 attributes are the event attributes without module, msg, msg_index and mode', async () => {
    const item = await session((trx, items) => emit(trx, items))

    expect(item.attributes).toEqual({ vs_id: '7', schema_id: '3', role: 'ISSUER' })
  })

  test('L963 attributes stay as emitted: no key is invented for an omitted id', async () => {
    const e = vpr('ac', 'credential_issuance', { exchange_id: 'x1', issuer_vs_id: '4' }, 0)
    const item = await session((trx, items) => emit(trx, items, { event: e }))

    expect(Object.keys(item.attributes).sort()).toEqual(['exchange_id', 'issuer_vs_id'])
    expect(item.attributes).not.toHaveProperty('issuer_accreditation_id')
  })

  test('L963 attribute values stay strings as emitted', async () => {
    const e = sdk('cosmos.group.v1.EventExec', { proposal_id: q(5) }, 0)
    const item = await session((trx, items) => emit(trx, items, { event: e }))

    expect(item.attributes).toEqual({ proposal_id: '"5"' })
  })

  test('L964 entity type and key are those of the entity written', async () => {
    const item = await session((trx, items) => emit(trx, items, { def: COMP, key: '7/3/ISSUER' }))

    expect(item.entityType).toBe('SPEC_COMPOSITE')
    expect(item.entityKey).toBe('7/3/ISSUER')
  })

  test('L966 changes are the fields the item sets', async () => {
    const item = await session((trx, items) => emit(trx, items, { changes: { label: 'new', amount: '5' } }))

    expect(item.changes).toEqual({ label: 'new', amount: '5' })
  })

  test('L969 an event without a module attribute gets the module of its SDK family', async () => {
    const cases: [string, string][] = [
      ['cosmos.group.v1.EventExec', 'group'],
      ['set_feegrant', 'feegrant'],
      ['create_validator', 'staking'],
      ['transfer', 'bank'],
      ['slash', 'slashing'],
    ]
    for (const [type, module] of cases) {
      const e = sdk(type, {}, 0)
      const item = await session((trx, items) => emit(trx, items, { event: e }))

      expect([type, item.eventModule]).toEqual([type, module])
      expect(item.eventType).toBe(type)
    }
  })

  test('L969 a poa event is attributed to poa', async () => {
    const e = sdk('add_validator', { validator: 'verana1v', tokens: '5' }, 0)
    const item = await session((trx, items) => emit(trx, items, { event: e }))

    expect(item.eventModule).toBe('poa')
  })
})

describe('ActivityItem fields outside a message (L953-961, L5483)', () => {
  test('L954 an ante item has origin TX, a hash, and no message, signer or acting corporation', async () => {
    const batch = batchOf({ origin: 'TX', txIndex: 0, txHash: TX_HASH, ante: true })
    const e = sdk('use_feegrant', { granter: 'verana1g', grantee: USER })
    const item = await session((trx, items) => emit(trx, items, { batch, event: e }))

    expect(item.origin).toBe('TX')
    expect(item.txHash).toBe(TX_HASH)
    expect(item.msgIndex).toBeNull()
    expect(item.msg).toBeNull()
    expect(item.msgTypeUrl).toBeNull()
    expect(item.message).toBeNull()
    expect(item.signer).toBeNull()
    expect(item.corporationId).toBeNull()
    expect(item.eventModule).toBe('feegrant')
  })

  test('L953 an END_BLOCK item has no hash, index, message, signer or corporation', async () => {
    const batch = batchOf({ origin: 'END_BLOCK' })
    const e = vpr('td', 'close_epoch', { epoch: '3' }, null)
    const item = await session((trx, items) => emit(trx, items, { batch, event: e }))

    expect(item.origin).toBe('END_BLOCK')
    for (const v of [
      item.txHash,
      item.msgIndex,
      item.proposalId,
      item.msg,
      item.msgTypeUrl,
      item.message,
      item.signer,
      item.corporationId,
    ]) {
      expect(v).toBeNull()
    }
    expect(item.eventModule).toBe('td')
    expect(item.eventType).toBe('close_epoch')
    expect(item.height).toBe(77)
  })

  test('L955 a PROPOSAL item carries the proposal id and the inner message', async () => {
    const batch = signedBatch({
      origin: 'PROPOSAL',
      proposalId: '5',
      signer: POLICY,
      msg: msg(T.updateVs, { signer: POLICY, vsId: 7n }),
    })
    const item = await session((trx, items) =>
      emit(trx, items, { batch, event: vpr('vs', 'update_verifiable_service', { vs_id: '7' }, 0) })
    )

    expect(item.origin).toBe('PROPOSAL')
    expect(item.proposalId).toBe('5')
    expect(item.msg).toBe('MsgUpdateVerifiableService')
    expect(item.signer).toBe(POLICY)
  })

  test('L5483 a GENESIS item has no event, no attributes and no message', async () => {
    const blk = block({ height: 1, timeNs: 1_600_000_000_000_000_000n })
    const item = await session((trx, items) => emit(trx, items, { eventless: 'GENESIS', block: blk }))

    expect(item.origin).toBe('GENESIS')
    expect(item.height).toBe(1)
    expect(item.timeNs).toBe(1_600_000_000_000_000_000n)
    expect(item.eventModule).toBeNull()
    expect(item.eventType).toBeNull()
    expect(item.attributes).toEqual({})
    for (const v of [
      item.txHash,
      item.msgIndex,
      item.proposalId,
      item.msg,
      item.msgTypeUrl,
      item.message,
      item.signer,
      item.corporationId,
    ]) {
      expect(v).toBeNull()
    }
  })

  test('L1354 (ruling) the expiry of an exchange rate is an END_BLOCK item with no event', async () => {
    const item = await session((trx, items) =>
      emit(trx, items, { eventless: 'END_BLOCK', changes: { label: 'expired' } })
    )

    expect(item.origin).toBe('END_BLOCK')
    expect(item.eventModule).toBeNull()
    expect(item.eventType).toBeNull()
    expect(item.attributes).toEqual({})
    expect(item.msg).toBeNull()
    expect(item.txHash).toBeNull()
  })
})

describe('previous (L967)', () => {
  test('L967 previous is {} on the item that creates the entity', async () => {
    const item = await session((trx, items) => emit(trx, items, { entry: 1, changes: { label: 'a', amount: '1' } }))

    expect(item.previous).toEqual({})
  })

  test('L967 previous holds the values of the changed keys before the item', async () => {
    await create(COMP, '7/3', 10, { label: 'old', amount: '5' })
    const item = await session((trx, items) => emit(trx, items, { entry: 1, changes: { label: 'new' } }))

    expect(item.previous).toEqual({ label: 'old' })
    expect(item.changes).toEqual({ label: 'new' })
  })

  test('L967 previous is null for a key that had no value', async () => {
    await create(COMP, '7/3', 10, { label: 'old', amount: null })
    const item = await session((trx, items) => emit(trx, items, { entry: 1, changes: { label: 'new', amount: '9' } }))

    expect(item.previous).toEqual({ label: 'old', amount: null })
  })

  test('L967 previous has exactly the keys of changes', async () => {
    await create(COMP, '7/3', 10, { label: 'old', amount: '5' })
    const item = await session((trx, items) => emit(trx, items, { entry: 1, changes: { amount: '6' } }))

    expect(Object.keys(item.previous)).toEqual(['amount'])
  })

  test('L967 a new row of a reusable key has previous {} although the key had an earlier row', async () => {
    await create(COMP, '7/3', 10, { label: 'old', amount: '5' })
    const item = await session((trx, items) => emit(trx, items, { entry: 2, changes: { label: 'again' } }))

    expect(item.previous).toEqual({})
  })

  test('L967 a GENESIS item has previous {} even when the entity exists (restart compare)', async () => {
    await create(COMP, '7/3', 10, { label: 'old', amount: '5' })
    const item = await session((trx, items) =>
      emit(trx, items, { eventless: 'GENESIS', entry: 1, changes: { label: 'exported', amount: '5' } })
    )

    expect(item.previous).toEqual({})
    expect(item.changes).toEqual({ label: 'exported', amount: '5' })
  })

  test('L967 an item emitted before the write reads the state before it, the next item reads the written state', async () => {
    const [first, second] = await db.transaction(async (trx) => {
      const items = await under.createItemWriter(trx, store)
      await store.newEntry(trx, COMP, '7/3')
      const a = await emit(trx, items, { entry: 1, changes: { label: 'a' } })
      await store.write(trx, COMP, 1, 77, { label: 'a', amount: '1' })
      const b = await emit(trx, items, { entry: 1, changes: { label: 'b' } })
      await store.write(trx, COMP, 1, 77, { label: 'b', amount: '1' })
      await items.flush(trx)
      return [a, b]
    })

    expect(first.previous).toEqual({})
    expect(second.previous).toEqual({ label: 'a' })
  })
})

describe('response encoding of changes and previous (L966-967)', () => {
  test('L966 (ruling) changes and previous go through the field encoders of the entity', async () => {
    const t = 1_700_000_000n * 1_000_000_000n
    await create(KEEP, '1', 10, { label: 'k', expiration: t })
    const item = await session((trx, items) =>
      emit(trx, items, { def: KEEP, entry: 1, key: '1', changes: { expiration: t + 3600n * 1_000_000_000n } })
    )

    expect(item.changes).toEqual({ expiration: '2023-11-14T23:13:20Z' })
    expect(item.previous).toEqual({ expiration: '2023-11-14T22:13:20Z' })
  })
})

describe('ids and persistence (L949, L797)', () => {
  test('L949 ids are assigned in processing order, increasing with no gap', async () => {
    const ids = await session(async (trx, items) => {
      const out: number[] = []
      for (let i = 0; i < 4; i++) out.push((await emit(trx, items, { changes: { label: `v${i}` } })).id)
      return out
    })

    expect(ids[0]).toBe(1)
    expect(ids).toEqual([1, 2, 3, 4])
  })

  test('L949 flush stores the items in id order', async () => {
    await session(async (trx, items) => {
      for (let i = 0; i < 3; i++) await emit(trx, items, { changes: { label: `v${i}` } })
    })
    const rows = await db('activity_items').orderBy('id')

    expect(rows.map((r: { id: string }) => Number(r.id))).toEqual([1, 2, 3])
    expect(rows.map((r: { entity_type: string }) => r.entity_type)).toEqual([
      'SPEC_COMPOSITE',
      'SPEC_COMPOSITE',
      'SPEC_COMPOSITE',
    ])
  })

  test('L949 flush returns the items it stored', async () => {
    const stored = await db.transaction(async (trx) => {
      const items = await under.createItemWriter(trx, store)
      await emit(trx, items)
      await emit(trx, items)
      return items.flush(trx)
    })

    expect(stored.map((i) => i.id)).toEqual([1, 2])
  })

  test('L949 the stored row carries height, time as nanoseconds and the origin', async () => {
    await session((trx, items) => emit(trx, items))
    const [row] = await db('activity_items')

    expect(Number(row.height)).toBe(77)
    expect(BigInt(row.time_ns)).toBe(BLOCK_TIME)
    expect(row.origin).toBe('TX')
    expect(row.tx_hash).toBe(TX_HASH)
  })

  test('L949 (ruling) ids continue from the highest stored id when a writer starts again', async () => {
    await session(async (trx, items) => {
      await emit(trx, items)
      await emit(trx, items)
      await emit(trx, items)
    })
    const next = await session((trx, items) => emit(trx, items))

    expect(next.id).toBe(4)
  })

  test('L949 ids of one block follow the order of the emits across batches', async () => {
    const ids = await session(async (trx, items) => {
      const tx0 = await emit(trx, items, { batch: signedBatch({ txIndex: 0, msgIndex: 0 }) })
      const tx1 = await emit(trx, items, { batch: signedBatch({ txIndex: 1, msgIndex: 0 }) })
      const end = await emit(trx, items, {
        batch: batchOf({ origin: 'END_BLOCK' }),
        event: vpr('td', 'close_epoch', { epoch: '1' }, null),
      })
      return [tx0.id, tx1.id, end.id]
    })

    expect(ids).toEqual([...ids].sort((a, b) => a - b))
    expect(new Set(ids).size).toBe(3)
  })
})

describe('routing', () => {
  test('(ruling) the routing of an item is the one the entity route hook returns', async () => {
    const routing: Routing = {
      vsIds: [7],
      corporationIds: [2],
      corpAll: false,
      vidRefs: [],
      accounts: ['verana1x'],
      exchangeId: null,
      network: false,
    }
    const def: EntityDef = { ...COMP, route: () => routing }
    const item = await session((trx, items) => emit(trx, items, { def }))

    expect(item.routing).toEqual(routing)
  })

  test('(ruling) every item of an exchange batch carries the exchange id of its closing event', async () => {
    const closing = vpr('ac', 'credential_issuance', { exchange_id: 'Ex-1' }, 0)
    const batch = signedBatch({ events: [slashEvent(), closing] })
    const item = await session((trx, items) => emit(trx, items, { batch, event: slashEvent() }))

    expect(item.routing.exchangeId).toBe('Ex-1')
  })

  test('(ruling) a batch with no exchange event leaves the exchange id empty', async () => {
    const batch = signedBatch({ events: [slashEvent()] })
    const item = await session((trx, items) => emit(trx, items, { batch, event: slashEvent() }))

    expect(item.routing.exchangeId).toBeNull()
  })
})
