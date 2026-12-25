import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import { listMigrationFiles } from '../../../../src/common/utils/migrations'
import { CORPORATION_TU_TABLE, corporationTuFromRows, syncCorporationTu } from '../../../../src/modules/co/tu'
import { openEmptyDb } from '../../core/harness'

const migrations = path.join(process.cwd(), 'src', 'migrations')

const kept = async (db: Knex): Promise<Map<number, string>> =>
  new Map(
    ((await db(CORPORATION_TU_TABLE).select('entry_id', 'tu')) as { entry_id: string; tu: string }[]).map((r) => [
      Number(r.entry_id),
      String(r.tu),
    ])
  )

describe('the kept corporation tu follows the rows', () => {
  let t: Awaited<ReturnType<typeof openEmptyDb>>

  beforeAll(async () => {
    t = await openEmptyDb()
    for (const f of listMigrationFiles(migrations, '.ts'))
      await (await import(path.join(migrations, f.slice(0, -3)))).up(t.db)
  })
  afterAll(async () => {
    await t?.close()
  })

  const corporation = (id: number, from: number) =>
    t.db.raw(
      `INSERT INTO corporation_v (entry_id, valid_from, id, policy_address, created, language, vs_id, active_version, accepted_ngf_version, modified)
       VALUES (?, ?, ?, ?, 1, 'en', ?, 1, 1, 1)`,
      [id, from, id, `verana1p${id}`, id]
    )
  const deposit = (id: number, tu: string, from: number) =>
    t.db.raw(
      `INSERT INTO trust_deposit_v (entry_id, valid_from, corporation_id, tu, fiat_cost, unrepaid_slash, unrepaid_fiat, slash_count, excluded)
       VALUES (?, ?, ?, ?, 1, 0, 0, 0, false)`,
      [id, from, id, tu]
    )
  const supersede = (id: number, height: number) =>
    t.db.raw('UPDATE trust_deposit_v SET valid_to = ? WHERE entry_id = ? AND valid_to IS NULL', [height, id])
  const step = async (height: number): Promise<void> => {
    await t.db.transaction((trx) => syncCorporationTu(trx, height))
    expect(await kept(t.db)).toEqual(await t.db.transaction((trx) => corporationTuFromRows(trx)))
  }

  test('a corporation with no deposit ranks 0 and a deposit sets and moves its value', async () => {
    await corporation(1, 1)
    await corporation(2, 1)
    await deposit(2, '1.50', 1)
    await step(1)
    expect(await kept(t.db)).toEqual(
      new Map([
        [1, '0'],
        [2, '1.50'],
      ])
    )

    await corporation(3, 2)
    await supersede(2, 2)
    await deposit(2, '2.250', 2)
    await step(2)
    expect((await kept(t.db)).get(2)).toBe('2.250')
    expect((await kept(t.db)).get(3)).toBe('0')

    await deposit(1, '0.5', 3)
    await step(3)
    expect((await kept(t.db)).get(1)).toBe('0.5')

    // a block that touches nothing leaves the table as it is
    await step(4)
    expect((await kept(t.db)).size).toBe(3)
  })

  test('a changed scale is kept as the row shows it', async () => {
    await supersede(2, 5)
    await deposit(2, '2.25', 5)
    await step(5)
    expect((await kept(t.db)).get(2)).toBe('2.25')
  })

  test('the migration backfills the rows in force', async () => {
    await t.db.raw('TRUNCATE corporation_tu')
    const migration = await import(path.join(migrations, 'v5_core_004_corporation_tu'))
    await migration.down(t.db)
    await migration.up(t.db)
    expect(await kept(t.db)).toEqual(await t.db.transaction((trx) => corporationTuFromRows(trx)))
    expect((await kept(t.db)).size).toBe(3)
  })
})
