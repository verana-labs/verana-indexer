import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { emptyBlocks, genesisDoc, MemorySource, SEC, T0 } from '../../../fixtures/core/apply/blocks'
import { control } from '../../../fixtures/modules_m1a/control'
import type { TestDb } from '../harness'
import { items, makeApplier, openApplierDb, state } from './helpers'

let t: TestDb

beforeEach(async () => {
  control.reset()
  t = await openApplierDb()
})
afterEach(async () => {
  await t.close()
})

const at = (n: number) => T0 + BigInt(n) * SEC
const G1 = T0 - 5n * SEC
const first = {
  fx: {
    numeric: [
      { id: 1, name: 'one', amount: 1 },
      { id: 2, name: 'two', amount: 2 },
      { id: 3, name: 'three', amount: 3 },
    ],
    timed: [
      { id: 10, until: at(1000).toString() },
      { id: 11, until: at(30).toString() },
    ],
    single: 'v1',
  },
}
const exported = {
  td: { network_gas_price_native: '0.25' },
  fx: {
    numeric: [
      { id: 1, name: 'one', amount: 1 },
      { id: 2, name: 'deux', amount: 2 },
      { id: 4, name: 'four', amount: 4 },
    ],
    timed: [{ id: 11, until: at(30).toString() }],
    single: 'v2',
  },
}

// Segment 1: blocks 1-9 of test-1 (or fewer, to leave the earlier chain unfinished); the node then restarts as test-2 at
// height 10
async function firstSegment(blocks = 9): Promise<void> {
  await makeApplier(t, new MemorySource(genesisDoc('test-1', 1, G1, first), emptyBlocks(1, blocks, T0))).run()
}
const restartSource = (over: { initial?: number; time?: bigint; app?: unknown } = {}) =>
  new MemorySource(
    genesisDoc('test-2', over.initial ?? 10, over.time ?? at(60), over.app ?? exported),
    emptyBlocks(over.initial ?? 10, 3, at(61), 'test-2')
  )

describe('restart from an exported genesis', () => {
  test('R156-R160 A5 A8 compare: equal gives no item, changed and new give GENESIS, absent ends GENESIS_REMOVED', async () => {
    await firstSegment()
    const before = (await items(t.db)).length
    const result = await makeApplier(t, restartSource()).run()
    expect(result.error).toBeNull()
    const added = (await items(t.db)).slice(before)
    expect(added.map((i) => [i.origin, i.entity_type, i.entity_key, i.height, i.previous])).toEqual([
      ['GENESIS', 'FX_NUMERIC', '2', '10', {}],
      ['GENESIS', 'FX_NUMERIC', '4', '10', {}],
      ['GENESIS', 'FX_SINGLETON', 'fx', '10', {}],
      ['GENESIS', 'FX_NUMERIC', '3', '10', {}],
      ['GENESIS', 'FX_TIME', '10', '10', {}],
      [
        'END_BLOCK',
        'FX_TIME',
        '11',
        '10',
        { deleted: false, deleted_height: null, end_reason: null, deleted_at: null, deleted_tx_hash: null },
      ],
    ])
    expect(added.every((i) => i.time_ns === at(60).toString() || i.origin === 'END_BLOCK')).toBe(true)
    expect(added[0].changes).toEqual({ name: 'deux', amount: '2' })
    expect(added[3].changes).toMatchObject({
      deleted: true,
      deleted_height: '10',
      end_reason: 'GENESIS_REMOVED',
      deleted_tx_hash: null,
    })
    expect(typeof (added[3].changes as Record<string, unknown>).deleted_at).toBe('string')
    expect(await t.db('fx_numeric_v').where({ entry_id: 3 }).orderBy('valid_from')).toMatchObject([
      { valid_from: '1', valid_to: '10', deleted: false },
      {
        valid_from: '10',
        valid_to: null,
        deleted: true,
        end_reason: 'GENESIS_REMOVED',
        deleted_at: at(60).toString(),
        deleted_tx_hash: null,
      },
    ])
    // the equal entity 1 has one version only
    expect(await t.db('fx_numeric_v').where({ entry_id: 1 })).toHaveLength(1)
    // ids continue across segments
    const ids = (await items(t.db)).map((i) => Number(i.id))
    expect(ids).toEqual(ids.map((_, i) => i + 1))
  })

  test('a numeric-id tombstone that the next export still carries is unchanged, not created', async () => {
    await firstSegment()
    await makeApplier(t, restartSource()).run()
    expect(await t.db('fx_time_v').where({ entry_id: 11, deleted: true })).toHaveLength(1)
    const before = (await items(t.db)).length
    const third = new MemorySource(genesisDoc('test-3', 13, at(70), exported), emptyBlocks(13, 2, at(71), 'test-3'))
    const result = await makeApplier(t, third).run()
    expect(result.error).toBeNull()
    expect((await items(t.db)).slice(before)).toEqual([])
    expect(await t.db('fx_time_v').where({ entry_id: 11 }).orderBy('valid_from')).toHaveLength(2)
  })

  test('A8 an equal entry that came due during the downtime ends at the first block of the new segment', async () => {
    await firstSegment()
    await makeApplier(t, restartSource()).run()
    const tick = control.ticks.find((c) => c.height === 10)
    expect(tick).toMatchObject({ source: 'fx_expiry', afterNs: at(8), timeNs: at(61) })
    expect(await t.db('fx_time_v').where({ entry_id: 11 }).orderBy('valid_from')).toMatchObject([
      { valid_to: '10', deleted: false },
      { valid_from: '10', deleted: true, end_reason: 'EXPIRED' },
    ])
  })

  test('R157 R160 A7 segment rows: the earlier one is closed at its last block, history and vpr_id stay', async () => {
    await firstSegment()
    await makeApplier(t, restartSource()).run()
    const segs = await t.db('segments').orderBy('seq')
    expect(segs).toMatchObject([
      { seq: 1, chain_id: 'test-1', kind: 'FIRST', initial_height: '1', last_height: '9', vpr_id: 'test-1' },
      { seq: 2, chain_id: 'test-2', kind: 'EXPORTED', initial_height: '10', last_height: null, vpr_id: 'test-1' },
    ])
    expect(await state(t.db)).toMatchObject({ history_complete: true, vpr_id: 'test-1', processed_height: '12' })
    expect((await t.db('blocks').orderBy('height')).map((b) => [b.height, b.segment])).toEqual([
      ...[1, 2, 3, 4, 5, 6, 7, 8, 9].map((h) => [String(h), 1]),
      ...[10, 11, 12].map((h) => [String(h), 2]),
    ])
  })

  test('R159 the step 4 hook runs after the compare, once, with the new segment', async () => {
    await firstSegment()
    await makeApplier(t, restartSource()).run()
    expect(control.restarts).toEqual([{ seq: 2, chainId: 'test-2' }])
  })

  test('A7 an earlier chain node finishes block initial_height - 1 first', async () => {
    await firstSegment(5)
    const previous = new MemorySource(genesisDoc('test-1', 1, G1, first), emptyBlocks(6, 4, at(5)))
    const result = await makeApplier(t, restartSource(), { previousSource: previous }).run()
    expect(result.error).toBeNull()
    expect(await t.db('segments').where('seq', 1).first()).toMatchObject({ last_height: '9' })
    expect(await state(t.db)).toMatchObject({ processed_height: '12' })
    expect((await t.db('blocks').where('segment', 1)).length).toBe(9)
  })

  test('A7 an earlier chain that cannot be finished is refused, with or without a node of it', async () => {
    await firstSegment(5)
    const previous = new MemorySource(genesisDoc('test-1', 1, G1, first), [])
    for (const options of [{ previousSource: previous }, {}]) {
      const result = await makeApplier(t, restartSource(), options).run()
      expect(result.status).toBe('stopped')
      expect(result.error?.message).toContain('the earlier chain is not finished')
      expect(await t.db('segments')).toHaveLength(1)
      expect(await state(t.db)).toMatchObject({ processed_height: '5' })
    }
  })

  test('a restart onto a node that serves the genesis of an earlier segment is refused', async () => {
    await firstSegment()
    await makeApplier(t, restartSource()).run()
    const result = await makeApplier(t, new MemorySource(genesisDoc('test-1', 1, G1, first), [])).run()
    expect(result.status).toBe('stopped')
    expect(result.error?.message).toContain('earlier segment')
  })
})

describe('restart step 1 refusals', () => {
  const refused = async (source: MemorySource, vprId?: string) => {
    await firstSegment()
    const result = await makeApplier(t, source, { vprId }).run()
    expect(result.status).toBe('stopped')
    expect(await t.db('segments')).toHaveLength(1)
    expect(await t.db('blocks')).toHaveLength(9)
    expect(await state(t.db)).toMatchObject({ is_crawling: false, processed_height: '9' })
    expect((await state(t.db)).last_error).toMatchObject({ service: 'apply' })
    expect(result.error?.message).toContain('genesis does not continue the indexed chain: start a separate index')
    return result.error?.message as string
  }

  test('L5487 initial_height not above the last processed block', async () => {
    expect(await refused(restartSource({ initial: 9 }))).toContain(
      'initial_height 9 is not above the last processed block 9'
    )
  })

  test('L5487 genesis_time before the last block time', async () => {
    expect(await refused(restartSource({ time: at(2) }))).toContain('genesis_time is before')
  })

  test('L5487 D11 vpr_id of the genesis or of the configuration differs from the indexed one', async () => {
    expect(await refused(restartSource(), 'another')).toContain('vpr_id another is not the indexed test-1')
  })

  test('a vpr_id the genesis carries and that differs is refused', async () => {
    const app = { ...exported, vpr_id: 'other-vpr' }
    expect(await refused(restartSource({ app }))).toContain('vpr_id other-vpr')
  })

  test('the same vpr_id configured on both starts continues', async () => {
    await makeApplier(t, new MemorySource(genesisDoc('test-1', 1, G1, first), emptyBlocks(1, 9, T0)), {
      vprId: 'vpr-a',
    }).run()
    const result = await makeApplier(t, restartSource(), { vprId: 'vpr-a' }).run()
    expect(result.status).toBe('done')
    expect(await state(t.db)).toMatchObject({ vpr_id: 'vpr-a' })
  })
})

describe('first genesis after a failed continuity check starts a separate index', () => {
  test('a fresh database seeds the genesis as a first segment of kind EXPORTED with history_complete false', async () => {
    const result = await makeApplier(t, restartSource({ initial: 5 })).run()
    expect(result.status).toBe('done')
    expect(await state(t.db)).toMatchObject({ history_complete: false })
    expect(await t.db('segments').first()).toMatchObject({ kind: 'EXPORTED', seq: 1 })
  })
})
