import path from 'node:path'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import {
  type EcsEntry,
  ecsInForce,
  ecsWhitelistAt,
  idsInForce,
  syncEcsWhitelist,
} from '../../../src/resolver/whitelist'
import { openEmptyDb } from '../core/harness'

// a listing time later than every creation time of the tests
const LATE = '9999-12-31T23:59:59Z'
const listed = (...ids: string[]): EcsEntry[] => ids.map((id) => ({ id, listed: LATE }))

let t: Awaited<ReturnType<typeof openEmptyDb>>

beforeEach(async () => {
  t = await openEmptyDb()
  for (const m of ['v5_core_001_baseline', 'v5_core_002_resolver', 'v5_core_005_r5_pin'])
    await (await import(path.join(process.cwd(), 'src', 'migrations', m))).up(t.db)
})
afterEach(async () => {
  await t.close()
})

describe('ECS whitelist versions', () => {
  test('no version before the first one', async () => {
    expect(await ecsWhitelistAt(t.db, 100)).toBeNull()
  })

  test('the version in force at a height is the last one that started at or before it', async () => {
    expect(await syncEcsWhitelist(t.db, listed('1'), 1)).toBe(true)
    expect(await syncEcsWhitelist(t.db, listed('1'), 5)).toBe(false)
    expect(await syncEcsWhitelist(t.db, listed('1', '10'), 8)).toBe(true)
    expect(await ecsWhitelistAt(t.db, 7)).toEqual({ entries: listed('1'), fromHeight: 1 })
    expect(await ecsWhitelistAt(t.db, 8)).toEqual({ entries: listed('1', '10'), fromHeight: 8 })
    expect(await ecsWhitelistAt(t.db, 99)).toEqual({ entries: listed('1', '10'), fromHeight: 8 })
  })

  test('a version is a list whose entries differ: the same ids with another listing time start one (L5775)', async () => {
    expect(await syncEcsWhitelist(t.db, [{ id: '1', listed: '2026-01-01T00:00:00Z' }], 1)).toBe(true)
    expect(await syncEcsWhitelist(t.db, [{ id: '1', listed: '2026-01-01T00:00:00Z' }], 4)).toBe(false)
    expect(await syncEcsWhitelist(t.db, [{ id: '1', listed: '2026-02-01T00:00:00Z' }], 6)).toBe(true)
    expect(await syncEcsWhitelist(t.db, [{ id: '1', listed: null }], 9)).toBe(true)
    expect((await ecsWhitelistAt(t.db, 9))?.fromHeight).toBe(9)
  })

  test('a start that processed no block with the previous version replaces it', async () => {
    await syncEcsWhitelist(t.db, listed('1'), 1)
    await syncEcsWhitelist(t.db, listed('2'), 6)
    await syncEcsWhitelist(t.db, listed('3'), 6)
    expect(await t.db('ecs_whitelist_version').orderBy('from_height').select('from_height', 'ecosystem_ids')).toEqual([
      { from_height: '1', ecosystem_ids: ['1'] },
      { from_height: '6', ecosystem_ids: ['3'] },
    ])
  })

  const versions = () => t.db('ecs_whitelist_version').orderBy('from_height').select('from_height', 'ecosystem_ids')

  test('a list that comes back after one that no block was processed with opens no version', async () => {
    await syncEcsWhitelist(t.db, listed('1'), 1)
    await syncEcsWhitelist(t.db, listed('2'), 4)
    expect(await syncEcsWhitelist(t.db, listed('1'), 4)).toBe(false)
    expect(await versions()).toEqual([{ from_height: '1', ecosystem_ids: ['1'] }])
    expect((await ecsWhitelistAt(t.db, 9))?.fromHeight).toBe(1)
  })

  test('a list that comes back after one a block was processed with is a version of its own', async () => {
    await syncEcsWhitelist(t.db, listed('1'), 1)
    await syncEcsWhitelist(t.db, listed('2'), 4)
    expect(await syncEcsWhitelist(t.db, listed('1'), 7)).toBe(true)
    expect(await versions()).toEqual([
      { from_height: '1', ecosystem_ids: ['1'] },
      { from_height: '4', ecosystem_ids: ['2'] },
      { from_height: '7', ecosystem_ids: ['1'] },
    ])
  })

  test('the same list at a later start writes nothing', async () => {
    await syncEcsWhitelist(t.db, listed('1'), 1)
    const writes: string[] = []
    const record = (q: { sql: string }) => writes.push(q.sql)
    t.db.on('query', record)
    expect(await syncEcsWhitelist(t.db, listed('1'), 5)).toBe(false)
    t.db.removeListener('query', record)
    expect(writes.filter((sql) => /^(insert|update|delete)/i.test(sql))).toEqual([])
    expect(await versions()).toEqual([{ from_height: '1', ecosystem_ids: ['1'] }])
  })

  test('a start repeated at the same block writes nothing the second time', async () => {
    await syncEcsWhitelist(t.db, listed('1'), 1)
    await syncEcsWhitelist(t.db, listed('2'), 4)
    for (const configured of [listed('2'), listed('1')]) {
      const writes: string[] = []
      const record = (q: { sql: string }) => writes.push(q.sql)
      await syncEcsWhitelist(t.db, configured, 4)
      t.db.on('query', record)
      await syncEcsWhitelist(t.db, configured, 4)
      t.db.removeListener('query', record)
      expect(writes.filter((sql) => /^(insert|update|delete)/i.test(sql))).toEqual([])
    }
    expect(await versions()).toEqual([{ from_height: '1', ecosystem_ids: ['1'] }])
  })

  test('the empty list is a version too', async () => {
    await syncEcsWhitelist(t.db, listed('1'), 1)
    await syncEcsWhitelist(t.db, [], 4)
    expect(await ecsWhitelistAt(t.db, 4)).toEqual({ entries: [], fromHeight: 4 })
  })

  test('a stored version with no entries column value reads as entries with no listing time', async () => {
    await t.db('ecs_whitelist_version').insert({ from_height: '1', ecosystem_ids: ['2', '3'] })
    expect(await ecsWhitelistAt(t.db, 1)).toEqual({
      entries: [
        { id: '2', listed: null },
        { id: '3', listed: null },
      ],
      fromHeight: 1,
    })
  })
})

describe('the ids in force at a block (L5775)', () => {
  const second = 1_000_000_000n
  const T0 = 1_700_000_000n * second
  const ecosystem = (id: string, from: number, created: bigint, to: number | null = null) =>
    t.db('ecosystem_v').insert({
      entry_id: id,
      valid_from: String(from),
      valid_to: to === null ? null : String(to),
      id,
      vs_id: '1',
      created: created.toString(),
      archived: false,
      language: 'en',
      active_version: 1,
      modified: created.toString(),
    })
  const at = async (entries: EcsEntry[], height: number): Promise<string[]> => {
    await t.db('ecs_whitelist_version').delete()
    await syncEcsWhitelist(t.db, entries, 1)
    return idsInForce(t.db, await ecsWhitelistAt(t.db, height), height)
  }

  test('an entry whose id names no Ecosystem at the block is void', async () => {
    await ecosystem('1', 5, T0)
    expect(await at(listed('1', '2'), 9)).toEqual(['1'])
    expect(await at(listed('1'), 4)).toEqual([])
  })

  test('an Ecosystem created later than the listing time voids the entry; created at the listing time does not', async () => {
    await ecosystem('1', 5, T0)
    await ecosystem('2', 5, T0 + 1n)
    await ecosystem('3', 5, T0 - 1n)
    const when = (id: string, text: string | null): EcsEntry => ({ id, listed: text })
    const time = '2023-11-14T22:13:20Z'
    expect(await at([when('1', time), when('2', time), when('3', time)], 9)).toEqual(['1', '3'])
  })

  test('the listing time is compared at full precision', async () => {
    await ecosystem('1', 5, T0)
    expect(await at([{ id: '1', listed: '2023-11-14T22:13:20.000000001Z' }], 9)).toEqual(['1'])
    expect(await at([{ id: '1', listed: '2023-11-14T22:13:19.999999999Z' }], 9)).toEqual([])
    expect(await at([{ id: '1', listed: '2023-11-14T22:13:20.0000000001Z' }], 9)).toEqual(['1'])
  })

  test('a listing time without an offset is read as UTC; a missing or other value voids the entry', async () => {
    await ecosystem('1', 5, T0)
    await ecosystem('2', 5, T0)
    await ecosystem('3', 5, T0)
    await ecosystem('4', 5, T0)
    expect(
      await at(
        [
          { id: '1', listed: '2023-11-14T22:13:20' },
          { id: '2', listed: null },
          { id: '3', listed: 'yesterday' },
          { id: '4', listed: '2023-11-14t22:13:20Z' },
        ],
        9
      )
    ).toEqual(['1'])
  })

  test('an entry with a listing time in the future stops being void at the block that creates the Ecosystem', async () => {
    await ecosystem('7', 8, T0)
    expect(await at(listed('7'), 7)).toEqual([])
    expect(await at(listed('7'), 8)).toEqual(['7'])
    expect(await at(listed('7'), 20)).toEqual(['7'])
  })

  test('a void entry stays void until a version lists it again with a new time', async () => {
    await ecosystem('1', 5, T0)
    const early = [{ id: '1', listed: '2000-01-01T00:00:00Z' }]
    await t.db('ecs_whitelist_version').delete()
    await syncEcsWhitelist(t.db, early, 1)
    await syncEcsWhitelist(t.db, listed('1'), 12)
    expect(await idsInForce(t.db, await ecsWhitelistAt(t.db, 11), 11)).toEqual([])
    expect(await idsInForce(t.db, await ecsWhitelistAt(t.db, 12), 12)).toEqual(['1'])
  })

  test('ecsInForce gives the ids and the first block of the version', async () => {
    await ecosystem('1', 5, T0)
    await syncEcsWhitelist(t.db, listed('1', '2'), 3)
    expect(await ecsInForce(t.db, 9)).toEqual({ ids: ['1'], fromHeight: 3 })
    expect(await ecsInForce(t.db, 2)).toEqual({ ids: [], fromHeight: null })
  })
})
