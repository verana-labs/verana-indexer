import path from 'node:path'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import { listMigrationFiles, MIGRATION_NAME } from '../../../src/common/utils/migrations'
import { openEmptyDb } from '../core/harness'

const dir = path.join(process.cwd(), 'src', 'migrations')
const all = listMigrationFiles(dir, '.ts').map((f) => f.slice(0, -3))
const files = all.filter((f) => f.startsWith('m4_'))
const before = all.filter((f) => f < 'm4_')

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

const shape = async (): Promise<{ columns: unknown[]; indexes: unknown[] }> => {
  const columns = await t.db.raw(
    `SELECT table_name, column_name, data_type, is_nullable, is_generated FROM information_schema.columns
     WHERE table_schema = current_schema() ORDER BY 1, 2`
  )
  const indexes = await t.db.raw(
    'SELECT tablename, indexname, indexdef FROM pg_indexes WHERE schemaname = current_schema() ORDER BY 1, 2'
  )
  return { columns: columns.rows, indexes: indexes.rows }
}

const indexNames = async (table: string): Promise<string[]> => {
  const { rows } = await t.db.raw(
    'SELECT indexname FROM pg_indexes WHERE schemaname = current_schema() AND tablename = ? ORDER BY 1',
    [table]
  )
  return (rows as { indexname: string }[]).map((r) => r.indexname)
}

describe('M4 migrations', () => {
  test('there is one de migration and its name is valid', () => {
    expect(files).toEqual(['m4_de_001_delegation'])
    for (const name of files) expect(MIGRATION_NAME.test(name)).toBe(true)
  })

  test('up adds the four entities, the slot table and the fee payments, down removes exactly them, and up again restores the shape', async () => {
    await upTo(before)
    const base = await tables()
    const baseShape = await shape()
    await upTo(files)
    const created = await tables()
    expect(created.filter((n) => !base.includes(n))).toEqual([
      'delegate_authorization_keys',
      'delegate_authorization_v',
      'fee_grant_keys',
      'fee_grant_v',
      'fee_payment',
      'feegrant_slot',
      'sponsor_failure_v',
      'sponsorship_keys',
      'sponsorship_v',
    ])
    const upShape = await shape()
    for (const name of [...files].reverse()) await (await load(name)).down(t.db)
    expect(await tables()).toEqual(base)
    expect(await shape()).toEqual(baseShape)
    await upTo(files)
    expect(await shape()).toEqual(upShape)
  })

  test('the list filters have their indexes, the live and expiry ones partial', async () => {
    await upTo([...before, ...files])
    expect(await indexNames('delegate_authorization_v')).toEqual(
      expect.arrayContaining([
        'delegate_authorization_v_corp_idx',
        'delegate_authorization_v_delegate_idx',
        'delegate_authorization_v_msg_types_idx',
        'delegate_authorization_v_live_idx',
        'delegate_authorization_v_expiry_idx',
      ])
    )
    expect(await indexNames('fee_grant_v')).toEqual(
      expect.arrayContaining([
        'fee_grant_v_grantor_idx',
        'fee_grant_v_grantee_idx',
        'fee_grant_v_kind_idx',
        'fee_grant_v_live_idx',
        'fee_grant_v_expiry_idx',
      ])
    )
    expect(await indexNames('sponsorship_v')).toEqual(
      expect.arrayContaining(['sponsorship_v_sponsor_idx', 'sponsorship_v_sponsored_idx', 'sponsorship_v_covers_idx'])
    )
    expect(await indexNames('sponsor_failure_v')).toEqual(
      expect.arrayContaining(['sponsor_failure_v_time_idx', 'sponsor_failure_v_tx_idx'])
    )
    expect(await indexNames('feegrant_slot')).toEqual(
      expect.arrayContaining(['feegrant_slot_open_idx', 'feegrant_slot_due_idx', 'feegrant_slot_grantee_idx'])
    )
    const { rows } = await t.db.raw(
      `SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = current_schema()
       AND indexname IN ('delegate_authorization_v_live_idx', 'fee_grant_v_live_idx', 'feegrant_slot_open_idx')`
    )
    for (const r of rows as { indexdef: string }[]) expect(r.indexdef).toContain('WHERE')
  })

  test('the history queries of GF-QRY-4 read the delegate acceptance items through their indexes', async () => {
    await upTo([...before, ...files])
    await t.db.raw(`
      INSERT INTO activity_items (id, height, time_ns, origin, entity_type, entity_key, event_type, changes)
      SELECT n, n, n, 'TX', CASE n % 3 WHEN 0 THEN 'DELEGATE_AUTHORIZATION' ELSE 'CORPORATION' END,
        (n % 7)::text || '/verana1d' || (n % 13)::text, 'accept_corporation_governance_framework', '{}'::jsonb
      FROM generate_series(1, 20000) AS n
    `)
    await t.db.raw('ANALYZE activity_items')
    const explain = async (sql: string): Promise<string> => {
      let rows: Record<string, string>[] = []
      await t.db.transaction(async (trx) => {
        await trx.raw('SET LOCAL enable_seqscan = off')
        await trx.raw('SET LOCAL enable_bitmapscan = off')
        rows = (await trx.raw(`EXPLAIN ${sql}`)).rows
      })
      return rows.map((r) => r['QUERY PLAN']).join('\n')
    }
    expect(
      await explain(
        `SELECT id FROM activity_items WHERE entity_type = 'DELEGATE_AUTHORIZATION' AND split_part(entity_key, '/', 1) = '3' ORDER BY id DESC LIMIT 64`
      )
    ).toContain('activity_items_delegate_corporation_idx')
    expect(
      await explain(
        `SELECT id FROM activity_items WHERE entity_type = 'DELEGATE_AUTHORIZATION' AND split_part(entity_key, '/', 2) = 'verana1d5' ORDER BY id DESC LIMIT 64`
      )
    ).toContain('activity_items_delegate_delegate_idx')
  })

  test('a slot span must end after it starts', async () => {
    await upTo([...before, ...files])
    await expect(
      t.db('feegrant_slot').insert({ granter: 'a', grantee: 'b', valid_from: '5', valid_to: '5' })
    ).rejects.toThrow()
    await t.db('feegrant_slot').insert({ granter: 'a', grantee: 'b', valid_from: '5', valid_to: '6' })
    await t.db('feegrant_slot').insert({ granter: 'a', grantee: 'b', valid_from: '6', valid_to: null })
    await expect(
      t.db('feegrant_slot').insert({ granter: 'a', grantee: 'b', valid_from: '7', valid_to: null })
    ).rejects.toThrow()
  })

  test('a transaction has one fee payment row', async () => {
    await upTo([...before, ...files])
    const row = {
      id: 1,
      height: 5,
      tx_idx: 0,
      time_ns: 1,
      tx_hash: 'AA',
      fee: '[]',
      fee_payer: 'p',
      fee_granter: 'g',
      sponsor_paid: false,
      grantee: 'e',
      failed: false,
    }
    await t.db('fee_payment').insert(row)
    await expect(t.db('fee_payment').insert({ ...row, id: 2 })).rejects.toThrow()
  })
})
