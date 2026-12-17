import path from 'node:path'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import { listMigrationFiles, MIGRATION_NAME } from '../../../src/common/utils/migrations'
import { openEmptyDb } from '../core/harness'

const dir = path.join(process.cwd(), 'src', 'migrations')
const all = listMigrationFiles(dir, '.ts').map((f) => f.slice(0, -3))
const files = all.filter((f) => f.startsWith('m5a2_'))
const before = all.filter((f) => f < 'm5a2_')

let t: Awaited<ReturnType<typeof openEmptyDb>>

beforeEach(async () => {
  t = await openEmptyDb()
})
afterEach(async () => {
  await t.close()
})

const load = (name: string): Promise<{ up(k: Knex): Promise<void>; down(k: Knex): Promise<void> }> =>
  import(path.join(dir, name))

const upTo = async (names: string[]): Promise<void> => {
  for (const name of names) await (await load(name)).up(t.db)
}

const tables = async (): Promise<string[]> => {
  const { rows } = await t.db.raw(
    'SELECT tablename FROM pg_tables WHERE schemaname = current_schema() ORDER BY tablename'
  )
  return (rows as { tablename: string }[]).map((r) => r.tablename)
}

const shape = async (): Promise<{ columns: unknown[]; indexes: unknown[]; constraints: unknown[] }> => {
  const columns = await t.db.raw(
    `SELECT table_name, column_name, data_type, is_nullable FROM information_schema.columns
     WHERE table_schema = current_schema() ORDER BY 1, 2`
  )
  const indexes = await t.db.raw(
    'SELECT tablename, indexname, indexdef FROM pg_indexes WHERE schemaname = current_schema() ORDER BY 1, 2'
  )
  const constraints = await t.db.raw(
    `SELECT conrelid::regclass::text AS tbl, conname, pg_get_constraintdef(oid) AS def FROM pg_constraint
     WHERE connamespace = current_schema()::regnamespace ORDER BY 1, 2`
  )
  return { columns: columns.rows, indexes: indexes.rows, constraints: constraints.rows }
}

const indexDefs = async (table: string): Promise<Record<string, string>> => {
  const { rows } = await t.db.raw(
    'SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = current_schema() AND tablename = ?',
    [table]
  )
  return Object.fromEntries((rows as { indexname: string; indexdef: string }[]).map((r) => [r.indexname, r.indexdef]))
}

describe('M5a2 migrations', () => {
  test('four td migrations with valid names', () => {
    expect(files).toEqual([
      'm5a2_td_001_trust_deposits',
      'm5a2_td_002_ecosystem_bars',
      'm5a2_td_003_mints_sanctions',
      'm5a2_td_004_epochs',
    ])
    for (const name of files) expect(MIGRATION_NAME.test(name)).toBe(true)
  })

  test('up adds the entities, the mint and sanction tables and the epoch state, down removes exactly them, and up again restores the shape', async () => {
    await upTo(before)
    const base = await tables()
    const baseShape = await shape()
    await upTo(files)
    expect((await tables()).filter((n) => !base.includes(n))).toEqual([
      'ecosystem_bar_keys',
      'ecosystem_bar_v',
      'epoch_v',
      'td_epoch_state',
      'td_mint',
      'td_sanction',
      'trust_deposit_v',
    ])
    const upShape = await shape()
    for (const name of [...files].reverse()) await (await load(name)).down(t.db)
    expect(await tables()).toEqual(base)
    expect(await shape()).toEqual(baseShape)
    await upTo(files)
    expect(await shape()).toEqual(upShape)
  })

  test('the lists have their indexes, the live ones partial', async () => {
    await upTo([...before, ...files])
    const deposits = await indexDefs('trust_deposit_v')
    for (const name of ['live_barred', 'live_excluded']) {
      expect(deposits[`trust_deposit_v_${name}_idx`]).toContain('WHERE')
    }
    expect(deposits.trust_deposit_v_live_barred_idx).toContain('unrepaid_slash > (0)')
    const bars = await indexDefs('ecosystem_bar_v')
    for (const name of ['ecosystem', 'corporation', 'live_ecosystem', 'live_corporation', 'deleted'])
      expect(Object.keys(bars)).toContain(`ecosystem_bar_v_${name}_idx`)
    for (const name of ['live_ecosystem', 'live_corporation', 'deleted'])
      expect(bars[`ecosystem_bar_v_${name}_idx`]).toContain('WHERE')
    const mints = await indexDefs('td_mint')
    for (const name of ['corporation', 'vs', 'schema', 'ecosystem', 'role', 'tx', 'time', 'batch', 'exchange'])
      expect(Object.keys(mints)).toContain(`td_mint_${name}_idx`)
    expect(mints.td_mint_exchange_idx).toContain('lower(exchange_id)')
    const sanctions = await indexDefs('td_sanction')
    for (const name of ['kind', 'corporation', 'ecosystem', 'time', 'participation', 'deposit'])
      expect(Object.keys(sanctions)).toContain(`td_sanction_${name}_idx`)
    expect(sanctions.td_sanction_deposit_idx).toContain('ptd_entry_id, kind, id')
    expect(Object.keys(await indexDefs('epoch_v'))).toContain('epoch_v_closed_height_idx')
  })

  test('a bar ends CLEARED or GENESIS_REMOVED only', async () => {
    await upTo([...before, ...files])
    const row = (over: Record<string, unknown>) => ({
      entry_id: 1,
      valid_from: 5,
      ecosystem_id: 3,
      corporation_id: 9,
      participations: '[]',
      ...over,
    })
    await t.db('ecosystem_bar_v').insert(row({ deleted: true, end_reason: 'CLEARED' }))
    await t.db('ecosystem_bar_v').insert(row({ entry_id: 2, deleted: true, end_reason: 'GENESIS_REMOVED' }))
    await expect(
      t.db('ecosystem_bar_v').insert(row({ entry_id: 3, deleted: true, end_reason: 'EMPTIED' }))
    ).rejects.toThrow(/end_reason/)
  })

  test('a sanction has one of five kinds and a bar change added or removed', async () => {
    await upTo([...before, ...files])
    const row = (over: Record<string, unknown>) => ({
      id: 1,
      kind: 'REPAYMENT',
      origin: 'TX',
      height: 5,
      time_ns: 5,
      corporation_id: 9,
      ...over,
    })
    await t.db('td_sanction').insert(row({ bar_change: 'removed' }))
    await expect(t.db('td_sanction').insert(row({ id: 2, kind: 'SLASH' }))).rejects.toThrow(/kind/)
    await expect(t.db('td_sanction').insert(row({ id: 3, bar_change: 'cleared' }))).rejects.toThrow(/bar_change/)
  })

  test('an epoch state row is a genesis or a close', async () => {
    await upTo([...before, ...files])
    const row = (over: Record<string, unknown>) => ({
      height: 1,
      time_ns: 1,
      kind: 'GENESIS',
      peg: '1',
      gas: '1',
      epoch_origin: 1,
      peg_height: 1,
      peg_time_ns: 1,
      ...over,
    })
    await t.db('td_epoch_state').insert(row({}))
    await t.db('td_epoch_state').insert(row({ height: 2, kind: 'CLOSE', last_closed_epoch: 0, peg_epoch: 0 }))
    await expect(t.db('td_epoch_state').insert(row({ height: 3, kind: 'EXPORT' }))).rejects.toThrow(/kind/)
  })
})
