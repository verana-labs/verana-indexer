import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { BlockRows, SkipCounter } from '../../../src/core/apply/buffers'
import { ProposalCache } from '../../../src/core/apply/proposals'
import { insertSegment } from '../../../src/core/apply/state'
import { markStopped } from '../../../src/core/apply/status'
import { storeGenesisProposals } from '../../../src/core/genesis/seed'
import type { DecodedBlock, DecodedMsg } from '../../../src/core/types'
import { COMPOSITE_ENTITY, NUMERIC_ENTITY } from '../../fixtures/entities'
import { chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from './harness'

let t: TestDb

beforeEach(async () => {
  t = await openTestDb()
})
afterEach(async () => {
  await t.close()
})

const NUL = '\u0000'
const FFFD = String.fromCodePoint(0xfffd)
const T0 = 1764597200n * 1000000000n

// a NUL in chain data reads back as U+FFFD at every sink (deviation from the spec: the chain value is not served)
describe('NUL characters in every stored string', () => {
  test('proposal cache: jsonb messages and the cached copy', async () => {
    const msg: DecodedMsg = {
      typeUrl: `/x.Msg${NUL}`,
      value: { metadata: `a${NUL}b`, [`k${NUL}`]: [`c${NUL}`] },
      inner: null,
    }
    const cache = new ProposalCache()
    await cache.save(t.db as never, 5, new Map([['1', { messages: [msg], policy: `verana1p${NUL}` }]]))
    const row = await t.db('group_proposal_messages').where('proposal_id', '1').first()
    expect(row.messages[0].typeUrl).toBe(`/x.Msg${FFFD}`)
    expect(row.messages[0].value).toEqual({ metadata: `a${FFFD}b`, [`k${FFFD}`]: [`c${FFFD}`] })
    expect(row.group_policy_address).toBe(`verana1p${FFFD}`)
    expect(cache.lookup.proposal('1')?.messages[0].value).toEqual(row.messages[0].value)
  })

  test('genesis proposals', async () => {
    const appState = { group: { proposals: [{ id: '3', messages: [{ '@type': '/x.Msg', metadata: `g${NUL}` }] }] } }
    await storeGenesisProposals(t.db as never, appState, 1)
    const row = await t.db('group_proposal_messages').where('proposal_id', '3').first()
    expect(row.messages[0].value.metadata).toBe(`g${FFFD}`)
  })

  test('item writer: message, changes, previous, attributes and text fields', async () => {
    const msg: DecodedMsg = {
      typeUrl: '/verana.x.MsgDo',
      value: { signer: `s${NUL}`, memo: `m${NUL}`, nested: [{ a: `n${NUL}` }] },
      inner: null,
    }
    await t.db.transaction(async (trx) => {
      const event = chainEvent(`evt${NUL}`, { note: `v${NUL}`, [`key${NUL}`]: 'x', module: 'vs', msg_index: '0' })
      const source = handlerCtx(
        t,
        trx,
        5,
        T0,
        txBatch(msg, { txHash: `H${NUL}`, proposalId: `9${NUL}`, signer: `s${NUL}` }),
        event
      )
      await t.items.emit(source, NUMERIC_ENTITY, 7, '7', { name: `a${NUL}`, config: { x: `y${NUL}` } })
      await t.store.write(trx, NUMERIC_ENTITY, 7, 5, { name: `a${NUL}`, config: { x: `y${NUL}` } })
      await t.items.flush(trx)
    })
    await t.db.transaction(async (trx) => {
      const event = chainEvent('evt', { module: 'vs', msg_index: '0' })
      const source = handlerCtx(t, trx, 6, T0, txBatch(null), event)
      await t.items.emit(source, NUMERIC_ENTITY, 7, '7', { name: `b${NUL}` })
      await t.items.flush(trx)
    })
    const [first, second] = await t.db('activity_items').orderBy('id')
    expect(first.message).toEqual({ signer: `s${FFFD}`, memo: `m${FFFD}`, nested: [{ a: `n${FFFD}` }] })
    expect(first.changes).toEqual({ name: `a${FFFD}`, config: { x: `y${FFFD}` } })
    expect(first.attributes).toEqual({ note: `v${FFFD}`, [`key${FFFD}`]: 'x' })
    expect(first.event_type).toBe(`evt${FFFD}`)
    expect(first.tx_hash).toBe(`H${FFFD}`)
    expect(first.proposal_id).toBe(`9${FFFD}`)
    expect(first.signer).toBe(`s${FFFD}`)
    expect(first.msg_type_url).toBe('/verana.x.MsgDo')
    expect(second.previous).toEqual({ name: `a${FFFD}` })
  })

  test('item writer: entity key and the account array of the routing', async () => {
    await t.db.transaction(async (trx) => {
      const key = `1/verana1${NUL}d`
      const entryId = await t.store.newEntry(trx, COMPOSITE_ENTITY, key)
      const source = handlerCtx(t, trx, 5, T0, txBatch(null), chainEvent('e', { module: 'vs', msg_index: '0' }))
      await t.items.emit(source, COMPOSITE_ENTITY, entryId, key, { msg_types: [`/a${NUL}`] })
      await t.store.write(trx, COMPOSITE_ENTITY, entryId, 5, { msg_types: [`/a${NUL}`] })
      await t.items.flush(trx)
      expect(await t.store.liveKey(trx, COMPOSITE_ENTITY, key)).toBe(entryId)
    })
    const item = await t.db('activity_items').first()
    expect(item.entity_key).toBe(`1/verana1${FFFD}d`)
    expect(item.accounts).toEqual([`verana1${FFFD}d`])
    expect((await t.db('fx_composite_keys').first()).key).toBe(`1/verana1${FFFD}d`)
    const version = await t.db('fx_composite_v').first()
    expect(version.msg_types).toEqual([`/a${FFFD}`])
  })

  test('version store: text and jsonb fields', async () => {
    await t.db.transaction(async (trx) => {
      await t.store.write(trx, NUMERIC_ENTITY, 8, 5, { name: `n${NUL}`, config: { [`k${NUL}`]: `v${NUL}` } })
    })
    const row = await t.db('fx_numeric_v').where('entry_id', 8).first()
    expect(row.name).toBe(`n${FFFD}`)
    expect(row.config).toEqual({ [`k${FFFD}`]: `v${FFFD}` })
  })

  test('blocks and txs: hash, codespace, fee, payer and granter', async () => {
    const block: DecodedBlock = {
      chainId: 'test-1',
      height: 1,
      timeNs: T0,
      hash: `AB${NUL}`,
      txs: [
        {
          index: 0,
          hash: `T${NUL}`,
          code: 5,
          codespace: `sdk${NUL}`,
          log: `l${NUL}`,
          gasWanted: '1',
          gasUsed: '1',
          fee: [{ denom: `u${NUL}`, amount: '1' }],
          feePayer: `p${NUL}`,
          feeGranter: `g${NUL}`,
          declaredFeePayer: `d${NUL}`,
          messages: [],
          events: [],
        },
      ],
      preBlock: [],
      beginBlock: [],
      endBlock: [],
    }
    await insertSegment(t.db as never, {
      seq: 1,
      chainId: `c${NUL}`,
      kind: 'FIRST',
      initialHeight: 1,
      genesisTimeNs: T0,
      genesisHash: null,
      lastHeight: null,
      vprId: null,
    })
    const rows = new BlockRows()
    rows.add(block, 1, 1000)
    await t.db.transaction(async (trx) => rows.flush(trx, 1000))
    expect((await t.db('blocks').first()).hash).toBe(`AB${FFFD}`)
    const tx = await t.db('txs').first()
    expect(tx).toMatchObject({
      hash: `T${FFFD}`,
      codespace: `sdk${FFFD}`,
      log: `l${FFFD}`,
      fee_payer: `p${FFFD}`,
      fee_granter: `g${FFFD}`,
      declared_fee_payer: `d${FFFD}`,
    })
    expect(tx.fee).toEqual([{ denom: `u${FFFD}`, amount: '1' }])
    expect((await t.db('segments').first()).chain_id).toBe(`c${FFFD}`)
  })

  test('event skips', async () => {
    const skips = new SkipCounter()
    skips.add(`m${NUL}`, `t${NUL}`, 'OTHER', 3)
    await t.db.transaction(async (trx) => skips.flush(trx))
    const row = await t.db('event_skips').first()
    expect(row).toMatchObject({ event_module: `m${FFFD}`, event_type: `t${FFFD}` })
  })

  test('last_error and stopped_reason', async () => {
    await markStopped(t.db as never, `why${NUL}`, new Error(`boom${NUL}`))
    const row = await t.db('indexer_state').where('id', 1).first()
    expect(row.last_error.message).toBe(`boom${FFFD}`)
    expect(row.stopped_reason).toBe(`why${FFFD}`)
  })

  test('last_error of a database error carries only its code', async () => {
    const error = await t.db.raw('SELECT $$a$$::jsonb').catch((e: unknown) => e)
    await markStopped(t.db as never, 'fail-stop', error)
    const row = await t.db('indexer_state').where('id', 1).first()
    expect(row.last_error.message).toMatch(/^database error \(22P02\)$/)
    expect(JSON.stringify(row.last_error)).not.toMatch(/select|jsonb/i)
  })
})
