import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import type { Version } from '../../../src/core/types'
import { COMPOSITE_ENTITY, NUMERIC_ENTITY, SINGLETON_ENTITY, TIME_ENDED_ENTITY } from '../../fixtures/entities'
import { openTestDb, type TestDb } from './harness'

let t: TestDb

beforeEach(async () => {
  t = await openTestDb()
})

afterEach(async () => {
  await t.close()
})

const write = (def: typeof NUMERIC_ENTITY, id: number, height: number, fields: Record<string, unknown>) =>
  t.db.transaction((trx) => t.store.write(trx, def, id, height, fields))

const rows = (table: string) => t.db(table).orderBy(['entry_id', 'valid_from'])

describe('versions of a numeric chain-id entity (R90)', () => {
  test('a second write in the same block rewrites that block version in place', async () => {
    await write(NUMERIC_ENTITY, 7, 5, { name: 'a', amount: 1 })
    const second = await write(NUMERIC_ENTITY, 7, 5, { name: 'b' })

    expect(second.created).toBe(false)
    const stored = await rows('fx_numeric_v')
    expect(stored).toHaveLength(1)
    expect(stored[0]).toMatchObject({ entry_id: '7', valid_from: '5', valid_to: null, name: 'b', amount: '1' })
  })

  test('a write in a later block closes the current version and opens a new one', async () => {
    const first = await write(NUMERIC_ENTITY, 7, 5, { name: 'a', amount: 1 })
    const next = await write(NUMERIC_ENTITY, 7, 9, { amount: 2 })

    expect(first.created).toBe(true)
    expect(next.created).toBe(false)
    expect(next.version.fields).toMatchObject({ name: 'a', amount: '2' })
    const stored = await rows('fx_numeric_v')
    expect(stored.map((r) => [r.valid_from, r.valid_to])).toEqual([
      ['5', '9'],
      ['9', null],
    ])
  })

  test('get returns the version in force at every height around a change', async () => {
    await write(NUMERIC_ENTITY, 7, 5, { name: 'a' })
    await write(NUMERIC_ENTITY, 7, 9, { name: 'b' })

    const at = async (h: number) => (await t.store.get(t.db, NUMERIC_ENTITY, 7, h))?.fields.name ?? null
    expect([await at(4), await at(5), await at(8), await at(9), await at(10), await at(1000)]).toEqual([
      null,
      'a',
      'a',
      'b',
      'b',
      'b',
    ])
  })

  test('list returns the entries live at the height, ascending by entry id', async () => {
    await write(NUMERIC_ENTITY, 3, 5, { name: 'c' })
    await write(NUMERIC_ENTITY, 1, 6, { name: 'a' })
    await write(NUMERIC_ENTITY, 2, 7, { name: 'b' })

    const names = async (h: number) =>
      (await t.store.list(t.db, NUMERIC_ENTITY, {}, h, { limit: 10 })).map((v) => v.fields.name)
    expect([await names(4), await names(5), await names(6), await names(7)]).toEqual([
      [],
      ['c'],
      ['a', 'c'],
      ['a', 'b', 'c'],
    ])
  })

  test('the tombstone is visible from deleted_height and hidden from lists unless includeDeleted', async () => {
    await write(NUMERIC_ENTITY, 7, 5, { name: 'a' })
    await write(NUMERIC_ENTITY, 7, 12, {
      deleted: true,
      deleted_height: 12,
      end_reason: 'REVOKED',
      deleted_at: 12000000000,
    })

    const get = (h: number) => t.store.get(t.db, NUMERIC_ENTITY, 7, h)
    expect((await get(11))?.fields.deleted).toBe(false)
    const tomb = await get(12)
    expect(tomb?.fields).toMatchObject({ name: 'a', deleted: true, deleted_height: 12n, end_reason: 'REVOKED' })
    expect((await get(500))?.fields.deleted).toBe(true)

    const list = (h: number, includeDeleted?: boolean) =>
      t.store.list(t.db, NUMERIC_ENTITY, { includeDeleted }, h, { limit: 10 })
    expect(await list(11)).toHaveLength(1)
    expect(await list(12)).toHaveLength(0)
    expect(await list(12, true)).toHaveLength(1)
  })

  test('liveKey of a numeric id is the id while the entry is live and null after deletion', async () => {
    expect(await t.store.liveKey(t.db, NUMERIC_ENTITY, '7')).toBeNull()
    await write(NUMERIC_ENTITY, 7, 5, { name: 'a' })
    expect(await t.store.liveKey(t.db, NUMERIC_ENTITY, '7')).toBe(7)
    await write(NUMERIC_ENTITY, 7, 6, { deleted: true, deleted_height: 6 })
    expect(await t.store.liveKey(t.db, NUMERIC_ENTITY, '7')).toBeNull()
  })

  test('newEntry of a numeric key is the key itself', async () => {
    await t.db.transaction(async (trx) => {
      expect(await t.store.newEntry(trx, NUMERIC_ENTITY, '42')).toBe(42)
      await expect(t.store.newEntry(trx, NUMERIC_ENTITY, 'abc')).rejects.toThrow()
    })
  })

  test('a write before the current version is refused', async () => {
    await write(NUMERIC_ENTITY, 7, 9, { name: 'a' })
    await expect(write(NUMERIC_ENTITY, 7, 5, { name: 'b' })).rejects.toThrow(/before its version/)
  })

  test('an unknown field is refused', async () => {
    await expect(write(NUMERIC_ENTITY, 7, 5, { nope: 1 })).rejects.toThrow(/unknown field/)
  })

  test('values round trip: int8 as bigint, numeric as exact string, jsonb parsed', async () => {
    await write(NUMERIC_ENTITY, 7, 5, {
      vs_id: 9007199254740993n,
      amount: '250000000000000000123',
      config: { a: [1, 2], b: 'x' },
      modified: 1764597200123456789n,
    })
    const v = (await t.store.get(t.db, NUMERIC_ENTITY, 7, 5)) as Version
    expect(v.fields).toMatchObject({
      vs_id: 9007199254740993n,
      amount: '250000000000000000123',
      config: { a: [1, 2], b: 'x' },
      modified: 1764597200123456789n,
    })
  })
})

describe('composite reusable key (R88, R99)', () => {
  const key = '3/verana1abc'

  test('a reused key opens a new entry id and the old keys row stops being live', async () => {
    const first = await t.db.transaction(async (trx) => {
      const id = await t.store.newEntry(trx, COMPOSITE_ENTITY, key)
      await t.store.write(trx, COMPOSITE_ENTITY, id, 5, { vs_id: 1, limit: 10 })
      return id
    })
    expect(first).toBe(1)
    expect(await t.store.liveKey(t.db, COMPOSITE_ENTITY, key)).toBe(1)

    const second = await t.db.transaction(async (trx) => {
      await expect(t.store.newEntry(trx, COMPOSITE_ENTITY, key)).rejects.toThrow(/is live/)
      return 0
    })
    expect(second).toBe(0)

    const replacement = await t.db.transaction(async (trx) => {
      await t.store.write(trx, COMPOSITE_ENTITY, first, 8, { deleted: true, deleted_height: 8, end_reason: 'REPLACED' })
      const id = await t.store.newEntry(trx, COMPOSITE_ENTITY, key)
      await t.store.write(trx, COMPOSITE_ENTITY, id, 8, { vs_id: 1, limit: 20 })
      return id
    })
    expect(replacement).toBe(2)
    expect(await t.store.liveKey(t.db, COMPOSITE_ENTITY, key)).toBe(2)

    const keys = await t.db('fx_composite_keys').orderBy('entry_id')
    expect(keys).toMatchObject([
      { key, entry_id: '1', live: false, created_height: '5', ended_height: '8' },
      { key, entry_id: '2', live: true, created_height: '8', ended_height: null },
    ])

    const ids = async (h: number, includeDeleted = false) =>
      (await t.store.list(t.db, COMPOSITE_ENTITY, { includeDeleted }, h, { limit: 10 })).map((v) => [v.entryId, v.key])
    expect(await ids(7)).toEqual([[1, key]])
    expect(await ids(8)).toEqual([[2, key]])
    expect(await ids(8, true)).toEqual([
      [1, key],
      [2, key],
    ])
  })

  test('get of the replaced entry stays served as a tombstone', async () => {
    const id = await t.db.transaction(async (trx) => {
      const e = await t.store.newEntry(trx, COMPOSITE_ENTITY, key)
      await t.store.write(trx, COMPOSITE_ENTITY, e, 5, { limit: 10 })
      await t.store.write(trx, COMPOSITE_ENTITY, e, 8, { deleted: true, deleted_height: 8, end_reason: 'REPLACED' })
      return e
    })
    const tomb = await t.store.get(t.db, COMPOSITE_ENTITY, id, 20)
    expect(tomb).toMatchObject({ key, fields: { deleted: true, end_reason: 'REPLACED', limit: '10' } })
  })

  test('counters are deterministic: loaded once from the maximum, then incremented in memory', async () => {
    await t.db.transaction(async (trx) => {
      for (const k of ['a', 'b', 'c']) {
        const id = await t.store.newEntry(trx, COMPOSITE_ENTITY, k)
        await t.store.write(trx, COMPOSITE_ENTITY, id, 5, { limit: 1 })
      }
    })
    t.store.reset()
    const next = await t.db.transaction((trx) => t.store.newEntry(trx, COMPOSITE_ENTITY, 'd'))
    expect(next).toBe(4)
  })

  test('a rolled back newEntry leaves no key row, and reset restores the counter', async () => {
    await expect(
      t.db.transaction(async (trx) => {
        await t.store.newEntry(trx, COMPOSITE_ENTITY, 'x')
        throw new Error('boom')
      })
    ).rejects.toThrow('boom')
    t.store.reset()
    expect(await t.db.transaction((trx) => t.store.newEntry(trx, COMPOSITE_ENTITY, 'x'))).toBe(1)
  })

  test('writing an entry that has no key row is refused', async () => {
    await expect(write(COMPOSITE_ENTITY, 99, 5, { limit: 1 })).rejects.toThrow(/no key row/)
  })

  test('entry counters of two entity types are independent', async () => {
    await t.db.transaction(async (trx) => {
      expect(await t.store.newEntry(trx, COMPOSITE_ENTITY, 'a')).toBe(1)
      expect(await t.store.newEntry(trx, SINGLETON_ENTITY, 'network')).toBe(1)
    })
  })
})

describe('list filters and keyset paging', () => {
  beforeEach(async () => {
    for (let id = 1; id <= 7; id++)
      await write(NUMERIC_ENTITY, id, 5, { vs_id: id % 2 === 0 ? 20 : 10, name: `n${id}` })
  })

  test('pages ascending by entry id with the last id as cursor', async () => {
    const p1 = await t.store.list(t.db, NUMERIC_ENTITY, {}, 5, { limit: 3 })
    const p2 = await t.store.list(t.db, NUMERIC_ENTITY, {}, 5, { limit: 3, after: p1[p1.length - 1].entryId })
    const p3 = await t.store.list(t.db, NUMERIC_ENTITY, {}, 5, { limit: 3, after: p2[p2.length - 1].entryId })
    expect([p1, p2, p3].map((p) => p.map((v) => v.entryId))).toEqual([[1, 2, 3], [4, 5, 6], [7]])
  })

  test('pages descending', async () => {
    const p1 = await t.store.list(t.db, NUMERIC_ENTITY, {}, 5, { limit: 3, descending: true })
    const p2 = await t.store.list(t.db, NUMERIC_ENTITY, {}, 5, { limit: 3, descending: true, after: 5 })
    expect(p1.map((v) => v.entryId)).toEqual([7, 6, 5])
    expect(p2.map((v) => v.entryId)).toEqual([4, 3, 2])
  })

  test('equals filters on a stored field and on null', async () => {
    const twenty = await t.store.list(t.db, NUMERIC_ENTITY, { equals: { vs_id: 20n } }, 5, { limit: 10 })
    expect(twenty.map((v) => v.entryId)).toEqual([2, 4, 6])
    await write(NUMERIC_ENTITY, 8, 5, { name: 'no vs' })
    const none = await t.store.list(t.db, NUMERIC_ENTITY, { equals: { vs_id: null } }, 5, { limit: 10 })
    expect(none.map((v) => v.entryId)).toEqual([8])
    await expect(t.store.list(t.db, NUMERIC_ENTITY, { equals: { nope: 1 } }, 5, { limit: 1 })).rejects.toThrow()
  })

  test('an entry whose filtered field changed is listed by the value in force at the height', async () => {
    await write(NUMERIC_ENTITY, 1, 9, { vs_id: 20 })
    const at = async (h: number) =>
      (await t.store.list(t.db, NUMERIC_ENTITY, { equals: { vs_id: 20 } }, h, { limit: 10 })).map((v) => v.entryId)
    expect(await at(8)).toEqual([2, 4, 6])
    expect(await at(9)).toEqual([1, 2, 4, 6])
  })
})

describe('time-ended entity (R102)', () => {
  test('the version at the due block carries the end, the sweep adds swept_height later', async () => {
    await write(TIME_ENDED_ENTITY, 4, 5, { effective_until: 100000000000, state: 'VALIDATED' })
    await write(TIME_ENDED_ENTITY, 4, 20, {
      deleted: true,
      deleted_at: 100000000000,
      deleted_height: 20,
      end_reason: 'EXPIRED',
      state: 'VALIDATED',
    })
    await write(TIME_ENDED_ENTITY, 4, 22, { swept_height: 22 })

    const get = (h: number) => t.store.get(t.db, TIME_ENDED_ENTITY, 4, h)
    expect((await get(19))?.fields.deleted).toBe(false)
    expect((await get(21))?.fields).toMatchObject({ deleted: true, deleted_height: 20n, swept_height: null })
    expect((await get(22))?.fields).toMatchObject({ deleted: true, deleted_height: 20n, swept_height: 22n })
    expect(await t.store.list(t.db, TIME_ENDED_ENTITY, {}, 30, { limit: 5 })).toHaveLength(0)
  })

  test('a non nullable field must be present when the entry is created', async () => {
    await expect(write(TIME_ENDED_ENTITY, 4, 5, { effective_until: 1 })).rejects.toThrow()
  })
})

describe('singleton key', () => {
  test('the key maps to one entry and the entity has no deleted column', async () => {
    const id = await t.db.transaction(async (trx) => {
      const e = await t.store.newEntry(trx, SINGLETON_ENTITY, 'network')
      await t.store.write(trx, SINGLETON_ENTITY, e, 1, { value: 'x' })
      return e
    })
    expect(await t.store.liveKey(t.db, SINGLETON_ENTITY, 'network')).toBe(id)
    const v = await t.store.get(t.db, SINGLETON_ENTITY, id, 1)
    expect(v).toMatchObject({ key: 'network', fields: { value: 'x' } })
    expect(Object.keys(v?.fields ?? {})).toEqual(['value'])
  })
})
