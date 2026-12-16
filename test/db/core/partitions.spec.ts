import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { ensureBlockPartitions, ensurePartition } from '../../../src/core/store/partitions'
import { openTestDb, type TestDb } from './harness'

let t: TestDb

beforeEach(async () => {
  t = await openTestDb()
})

afterEach(async () => {
  await t.close()
})

const partitions = async (parent: string): Promise<string[]> => {
  const { rows } = await t.db.raw(
    `SELECT c.relname FROM pg_inherits i
     JOIN pg_class c ON c.oid = i.inhrelid
     JOIN pg_class p ON p.oid = i.inhparent
     JOIN pg_namespace n ON n.oid = p.relnamespace
     WHERE p.relname = ? AND n.nspname = ? ORDER BY 1`,
    [parent, t.schema]
  )
  return rows.map((r: { relname: string }) => r.relname)
}

const block = (height: number) => ({ height, time_ns: 1, hash: 'AA', tx_count: 0, segment: 1 })

describe('block and tx partitions (R148 storage)', () => {
  test('partitions of blocks and txs are created by height range, inside the transaction', async () => {
    await t.db.transaction((trx) => ensureBlockPartitions(trx, 2500, 1000))
    expect(await partitions('blocks')).toEqual(['blocks_p2000'])
    expect(await partitions('txs')).toEqual(['txs_p2000'])
  })

  test('creating an existing partition again is harmless', async () => {
    await t.db.transaction(async (trx) => {
      await ensurePartition(trx, 'blocks', 10, 1000)
      await ensurePartition(trx, 'blocks', 999, 1000)
    })
    expect(await partitions('blocks')).toEqual(['blocks_p0'])
  })

  test('rows land in the partition of their range', async () => {
    await t.db.transaction(async (trx) => {
      await ensureBlockPartitions(trx, 5, 1000)
      await ensureBlockPartitions(trx, 1500, 1000)
      await trx('blocks').insert([block(5), block(1500)])
    })
    const { rows } = await t.db.raw('SELECT tableoid::regclass::text AS part, height FROM blocks ORDER BY height')
    expect(rows.map((r: { part: string }) => r.part.replace(`${t.schema}.`, ''))).toEqual(['blocks_p0', 'blocks_p1000'])
  })

  test('a partition created in a transaction that rolls back leaves nothing', async () => {
    await expect(
      t.db.transaction(async (trx) => {
        await ensureBlockPartitions(trx, 3000, 1000)
        await trx('blocks').insert(block(3000))
        throw new Error('boom')
      })
    ).rejects.toThrow('boom')
    expect(await partitions('blocks')).toEqual([])
    expect(await partitions('txs')).toEqual([])
    const { rows } = await t.db.raw('SELECT count(*) AS n FROM blocks')
    expect(rows[0].n).toBe('0')
  })

  test('a height with no partition is refused', async () => {
    await expect(t.db('blocks').insert(block(42))).rejects.toThrow(/no partition/)
  })

  test('a tx row goes in the txs partition with the default columns', async () => {
    await t.db.transaction(async (trx) => {
      await ensureBlockPartitions(trx, 7, 1000)
      await trx('txs').insert({ height: 7, idx: 0, hash: 'AB', code: 0 })
    })
    expect(await t.db('txs')).toMatchObject([
      { height: '7', idx: 0, hash: 'AB', fee: [], fee_payer: null, declared_fee_payer: '', gas_wanted: '0' },
    ])
  })
})

describe('core tables', () => {
  test('the indexer_state singleton exists with its defaults and refuses a second row', async () => {
    expect(await t.db('indexer_state')).toMatchObject([
      {
        id: 1,
        chain_applied_height: '0',
        processed_height: '0',
        history_complete: false,
        vpr_id: null,
        is_running: false,
        is_crawling: false,
        stopped_at: null,
        stopped_reason: null,
        last_error: null,
        material_from_height: null,
      },
    ])
    await expect(t.db('indexer_state').insert({ id: 2 })).rejects.toThrow()
    await expect(t.db('indexer_state').insert({ id: 1 })).rejects.toThrow()
  })

  test('every table of the plan exists', async () => {
    const wanted = [
      'segments',
      'blocks',
      'txs',
      'activity_items',
      'entity_metric_changes',
      'entity_metric_current',
      'group_proposal_messages',
      'resolver_work',
      'resolver_schedule',
      'indexer_state',
    ]
    for (const table of wanted) expect(await t.db.schema.hasTable(table)).toBe(true)
  })

  test('activity_items has the routing columns and the indexes of the plan', async () => {
    const { rows } = await t.db.raw(
      `SELECT indexname FROM pg_indexes WHERE schemaname = ? AND tablename = 'activity_items' ORDER BY 1`,
      [t.schema]
    )
    const names = rows.map((r: { indexname: string }) => r.indexname)
    expect(names).toEqual(
      expect.arrayContaining([
        'activity_items_entity_idx',
        'activity_items_height_idx',
        'activity_items_vs_ids_idx',
        'activity_items_corporation_ids_idx',
        'activity_items_vid_refs_idx',
        'activity_items_accounts_idx',
      ])
    )
    const cols = await t
      .db('information_schema.columns')
      .where({ table_schema: t.schema, table_name: 'activity_items' })
      .pluck('column_name')
    expect(cols).toEqual(
      expect.arrayContaining([
        'vs_ids',
        'corporation_ids',
        'corp_all',
        'vid_refs',
        'accounts',
        'exchange_id',
        'network',
      ])
    )
  })

  test('the core migrations roll back cleanly', async () => {
    const path = await import('node:path')
    const { listMigrationFiles } = await import('../../../src/common/utils/migrations')
    const dir = path.join(process.cwd(), 'src', 'migrations')
    const files = listMigrationFiles(dir, '.ts')
      .filter((f) => f.startsWith('m1a_core_'))
      .reverse()
    for (const file of files) await (await import(path.join(dir, file))).down(t.db)
    for (const table of ['segments', 'blocks', 'txs', 'activity_items', 'indexer_state']) {
      expect(await t.db.schema.hasTable(table)).toBe(false)
    }
  })
})
