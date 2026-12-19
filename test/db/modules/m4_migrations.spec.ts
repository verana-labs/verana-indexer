import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { applyMigrations, openEmptyDb } from '../core/harness'

let t: Awaited<ReturnType<typeof openEmptyDb>>

beforeEach(async () => {
  t = await openEmptyDb()
})
afterEach(async () => {
  await t.close()
})

const indexNames = async (table: string): Promise<string[]> => {
  const { rows } = await t.db.raw(
    'SELECT indexname FROM pg_indexes WHERE schemaname = current_schema() AND tablename = ? ORDER BY 1',
    [table]
  )
  return (rows as { indexname: string }[]).map((r) => r.indexname)
}

describe('M4 migrations', () => {
  test('the list filters have their indexes, the live and expiry ones partial', async () => {
    await applyMigrations(t.db)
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
    await applyMigrations(t.db)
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
    await applyMigrations(t.db)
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
    await applyMigrations(t.db)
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
