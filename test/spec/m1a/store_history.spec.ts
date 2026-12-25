import { afterAll, beforeEach, describe, expect, test } from '@jest/globals'
import type { EntityDef, Fields, Store, Version } from '../../../src/core/types'
import { CHAIN, COMP, db, dropEntityTables, KEEP, OTHER, resetEntityTables } from './_db'
import { under } from './_stubs'

const NS = 1_000_000_000n
const live = (label: string, amount = '1'): Fields => ({ label, amount })
const ended = (label: string, height: number, reason: string, extra: Fields = {}): Fields => ({
  label,
  amount: '1',
  deleted: true,
  deleted_at: BigInt(1_700_000_000 + height) * NS,
  deleted_height: height,
  swept_height: null,
  end_reason: reason,
  deleted_tx_hash: null,
  ...extra,
})

let store: Store

const put = (def: EntityDef, entry: number, height: number, fields: Fields) =>
  db.transaction((trx) => store.write(trx, def, entry, height, fields))
const open = (def: EntityDef, key: string): Promise<number> => db.transaction((trx) => store.newEntry(trx, def, key))
const at = (def: EntityDef, entry: number, height: number): Promise<Version | null> => store.get(db, def, entry, height)
const isDeleted = (v: Version | null): boolean => v?.fields.deleted === true
const page = { limit: 100 }

afterAll(async () => {
  await dropEntityTables()
  await db.destroy()
})

beforeEach(async () => {
  await resetEntityTables()
  store = await under.createStore(db)
})

describe('the view at a height (L300-310)', () => {
  test('L1028 a get at a height before the entry was created finds nothing', async () => {
    await put(CHAIN, 5, 10, live('a'))

    expect(await at(CHAIN, 5, 9)).toBeNull()
    expect(await at(CHAIN, 6, 100)).toBeNull()
  })

  test('L300 an entry is visible from the height at which it was created', async () => {
    await put(CHAIN, 5, 10, live('a'))
    const v = await at(CHAIN, 5, 10)

    expect(v?.fields.label).toBe('a')
    expect(v?.validFrom).toBe(10)
    expect(v?.validTo).toBeNull()
    expect(typeof v?.entryId).toBe('number')
  })

  test('L300 a get returns the version in force at the height', async () => {
    await put(CHAIN, 5, 10, live('a'))
    await put(CHAIN, 5, 20, live('b'))

    expect((await at(CHAIN, 5, 15))?.fields.label).toBe('a')
    expect((await at(CHAIN, 5, 19))?.fields.label).toBe('a')
    expect((await at(CHAIN, 5, 20))?.fields.label).toBe('b')
    expect((await at(CHAIN, 5, 99))?.fields.label).toBe('b')
  })

  test('L300 a later change does not alter the view at an earlier height', async () => {
    await put(CHAIN, 5, 10, live('a'))
    const before = await at(CHAIN, 5, 12)
    await put(CHAIN, 5, 20, live('b'))

    expect((await at(CHAIN, 5, 12))?.fields).toEqual(before?.fields)
  })

  test('L300 the closed version ends where the next one starts', async () => {
    await put(CHAIN, 5, 10, live('a'))
    await put(CHAIN, 5, 20, live('b'))

    expect((await at(CHAIN, 5, 15))?.validTo).toBe(20)
    expect((await at(CHAIN, 5, 20))?.validTo).toBeNull()
  })

  test('L797 (ruling) two changes in one block leave one version for that block', async () => {
    await put(CHAIN, 5, 10, live('a'))
    await put(CHAIN, 5, 20, live('b'))
    await put(CHAIN, 5, 20, live('c'))

    expect((await at(CHAIN, 5, 19))?.fields.label).toBe('a')
    expect((await at(CHAIN, 5, 19))?.validTo).toBe(20)
    expect((await at(CHAIN, 5, 20))?.fields.label).toBe('c')
    const rows = await db(`${CHAIN.table}_v`).where({ entry_id: 5 }).count('* as n')
    expect(Number(rows[0].n)).toBe(2)
  })

  test('L300 a never-deleted entity carries no deleted marker', async () => {
    await put(KEEP, 1, 10, { label: 'k', expiration: 1_700_000_000n * NS })
    const v = await at(KEEP, 1, 10)

    expect(v?.fields).not.toHaveProperty('deleted')
    expect(v?.fields).not.toHaveProperty('end_reason')
  })
})

describe('deleted entries (L1028-1030, L889-894, L1057-1064)', () => {
  test('L1028 an entry is live before its deleted_height and a tombstone from it', async () => {
    await put(CHAIN, 5, 10, live('a'))
    await put(CHAIN, 5, 30, ended('a', 30, 'REVOKED'))

    expect(isDeleted(await at(CHAIN, 5, 29))).toBe(false)
    expect(isDeleted(await at(CHAIN, 5, 30))).toBe(true)
    expect(isDeleted(await at(CHAIN, 5, 99))).toBe(true)
  })

  test('L896 a live entry has no end data', async () => {
    await put(CHAIN, 5, 10, live('a'))
    const v = await at(CHAIN, 5, 10)

    expect(v?.fields.deleted ?? false).toBe(false)
    for (const name of ['deleted_at', 'deleted_height', 'swept_height', 'end_reason', 'deleted_tx_hash']) {
      expect(v?.fields[name] ?? null).toBeNull()
    }
  })

  test('L1028 the tombstone keeps the last state and carries the marker fields', async () => {
    await put(CHAIN, 5, 10, live('last state', '7'))
    await put(CHAIN, 5, 30, ended('last state', 30, 'REVOKED', { amount: '7', deleted_tx_hash: 'AB'.repeat(32) }))
    const v = await at(CHAIN, 5, 40)

    expect(v?.fields.label).toBe('last state')
    expect(v?.fields.amount).toBe('7')
    expect(v?.fields.end_reason).toBe('REVOKED')
    expect(Number(v?.fields.deleted_height)).toBe(30)
    expect(v?.fields.deleted_tx_hash).toBe('AB'.repeat(32))
    expect(BigInt(String(v?.fields.deleted_at))).toBe(BigInt(1_700_000_030) * NS)
  })

  test('L890 deleted_at keeps its sub-second part to the nanosecond', async () => {
    const exact = 1_700_000_000_123_456_789n
    await put(CHAIN, 5, 10, live('a'))
    await put(CHAIN, 5, 30, ended('a', 30, 'EXPIRED', { deleted_at: exact }))

    expect(BigInt(String((await at(CHAIN, 5, 30))?.fields.deleted_at))).toBe(exact)
  })

  test('L894 an end by time has no deleted_tx_hash and no swept_height until its sweep', async () => {
    await put(CHAIN, 5, 10, live('a'))
    await put(CHAIN, 5, 30, ended('a', 30, 'EXPIRED'))
    const v = await at(CHAIN, 5, 35)

    expect(v?.fields.deleted_tx_hash ?? null).toBeNull()
    expect(v?.fields.swept_height ?? null).toBeNull()
    expect(isDeleted(v)).toBe(true)
  })

  test('L892 the sweep sets swept_height later without moving deleted_height', async () => {
    await put(CHAIN, 5, 10, live('a'))
    await put(CHAIN, 5, 30, ended('a', 30, 'EXPIRED'))
    await put(CHAIN, 5, 40, ended('a', 30, 'EXPIRED', { swept_height: 40 }))

    expect((await at(CHAIN, 5, 35))?.fields.swept_height ?? null).toBeNull()
    expect(Number((await at(CHAIN, 5, 40))?.fields.swept_height)).toBe(40)
    expect(Number((await at(CHAIN, 5, 40))?.fields.deleted_height)).toBe(30)
    expect(isDeleted(await at(CHAIN, 5, 40))).toBe(true)
    expect(isDeleted(await at(CHAIN, 5, 29))).toBe(false)
  })

  test('L1057 a due entry ends at the first block at or after its end, before the sweep deletes it', async () => {
    await put(CHAIN, 5, 10, live('a'))
    // ended at block 30 by time; the sweep event comes at block 31
    await put(CHAIN, 5, 30, ended('a', 30, 'EXPIRED'))
    await put(CHAIN, 5, 31, ended('a', 30, 'EXPIRED', { swept_height: 31 }))

    expect(isDeleted(await at(CHAIN, 5, 30))).toBe(true)
    expect(Number((await at(CHAIN, 5, 30))?.fields.deleted_height)).toBe(30)
  })

  test('L1058 an end set in the past keeps its deleted_at before the block of the message', async () => {
    const past = 1_699_000_000n * NS
    await put(CHAIN, 5, 10, live('a'))
    await put(CHAIN, 5, 30, ended('a', 30, 'EXPIRED', { deleted_at: past }))
    const v = await at(CHAIN, 5, 30)

    expect(BigInt(String(v?.fields.deleted_at))).toBe(past)
    expect(Number(v?.fields.deleted_height)).toBe(30)
  })

  test('L1051 GENESIS_REMOVED ends at the initial height with the genesis time', async () => {
    const genesisTime = 1_800_000_000_500_000_000n
    await put(CHAIN, 5, 10, live('a'))
    await put(CHAIN, 5, 919, ended('a', 919, 'GENESIS_REMOVED', { deleted_at: genesisTime }))

    expect(isDeleted(await at(CHAIN, 5, 918))).toBe(false)
    expect((await at(CHAIN, 5, 919))?.fields.end_reason).toBe('GENESIS_REMOVED')
    expect(BigInt(String((await at(CHAIN, 5, 919))?.fields.deleted_at))).toBe(genesisTime)
  })
})

describe('lists (L382, L1028)', () => {
  test('L1028 a list excludes deleted entries unless include_deleted', async () => {
    await put(CHAIN, 1, 10, live('one'))
    await put(CHAIN, 2, 10, live('two'))
    await put(CHAIN, 2, 30, ended('two', 30, 'REVOKED'))

    const plain = await store.list(db, CHAIN, {}, 40, page)
    const all = await store.list(db, CHAIN, { includeDeleted: true }, 40, page)

    expect(plain.map((v) => v.entryId)).toEqual([1])
    expect(all.map((v) => v.entryId)).toEqual([1, 2])
    expect(isDeleted(all[1])).toBe(true)
  })

  test('L1028 a list at a height before the deletion still shows the entry', async () => {
    await put(CHAIN, 2, 10, live('two'))
    await put(CHAIN, 2, 30, ended('two', 30, 'REVOKED'))

    expect((await store.list(db, CHAIN, {}, 29, page)).map((v) => v.entryId)).toEqual([2])
    expect(await store.list(db, CHAIN, {}, 30, page)).toEqual([])
  })

  test('L300 a list at a height leaves out the entries created later', async () => {
    await put(CHAIN, 1, 10, live('one'))
    await put(CHAIN, 2, 20, live('two'))

    expect((await store.list(db, CHAIN, {}, 15, page)).map((v) => v.entryId)).toEqual([1])
    expect((await store.list(db, CHAIN, {}, 20, page)).map((v) => v.entryId)).toEqual([1, 2])
  })

  test('L300 a list shows each entry as it was at the height', async () => {
    await put(CHAIN, 1, 10, live('old'))
    await put(CHAIN, 1, 20, live('new'))

    expect((await store.list(db, CHAIN, {}, 15, page))[0].fields.label).toBe('old')
    expect((await store.list(db, CHAIN, {}, 25, page))[0].fields.label).toBe('new')
  })

  test('L382 a list is in id order, numerically, and pages after an entry id', async () => {
    for (const id of [9, 10, 100]) await put(CHAIN, id, 10, live(`e${id}`))

    expect((await store.list(db, CHAIN, {}, 10, { limit: 100 })).map((v) => v.entryId)).toEqual([9, 10, 100])
    expect((await store.list(db, CHAIN, {}, 10, { limit: 1 })).map((v) => v.entryId)).toEqual([9])
    expect((await store.list(db, CHAIN, {}, 10, { limit: 2, after: 9 })).map((v) => v.entryId)).toEqual([10, 100])
  })

  test('L300 a list filters on equality of stored fields', async () => {
    await put(CHAIN, 1, 10, live('red'))
    await put(CHAIN, 2, 10, live('blue'))
    await put(CHAIN, 3, 10, live('red'))

    const out = await store.list(db, CHAIN, { equals: { label: 'red' } }, 10, page)

    expect(out.map((v) => v.entryId)).toEqual([1, 3])
  })
})

describe('keys and row ids (L391, L1030, L1053)', () => {
  test('L391 row ids of a type are assigned in order from 1 with no gap', async () => {
    const ids = [await open(COMP, '1/a'), await open(COMP, '1/b'), await open(COMP, '2/a')]

    expect(ids).toEqual([1, 2, 3])
  })

  test('L391 each type has its own counter', async () => {
    await open(COMP, '1/a')
    await open(COMP, '1/b')

    expect(await open(OTHER, '1/a')).toBe(1)
    expect(await open(COMP, '1/c')).toBe(3)
  })

  test('L391 the live entry of a key is found by the key, none for an unknown key', async () => {
    expect(await store.liveKey(db, COMP, '1/a')).toBeNull()
    const id = await open(COMP, '1/a')
    await put(COMP, id, 10, live('a'))

    expect(await store.liveKey(db, COMP, '1/a')).toBe(id)
    expect(await store.liveKey(db, COMP, '1/b')).toBeNull()
  })

  test('L1028 the version of a keyed entry carries its key', async () => {
    const id = await open(COMP, '1/a')
    await put(COMP, id, 10, live('a'))

    expect((await at(COMP, id, 10))?.key).toBe('1/a')
  })

  test('L391 an ended key has no live entry', async () => {
    const id = await open(COMP, '1/a')
    await put(COMP, id, 10, live('a'))
    await put(COMP, id, 30, ended('a', 30, 'REVOKED'))

    expect(await store.liveKey(db, COMP, '1/a')).toBeNull()
  })

  test('L391 a key the chain reuses gets a new row id and the old row stays as a tombstone', async () => {
    const first = await open(COMP, '1/a')
    await put(COMP, first, 10, live('first'))
    await put(COMP, first, 30, ended('first', 30, 'REVOKED'))
    const second = await open(COMP, '1/a')
    await put(COMP, second, 40, live('second'))

    expect(second).toBeGreaterThan(first)
    expect(await store.liveKey(db, COMP, '1/a')).toBe(second)
    expect(isDeleted(await at(COMP, first, 50))).toBe(true)
    expect((await at(COMP, first, 50))?.fields.label).toBe('first')
    expect(isDeleted(await at(COMP, second, 50))).toBe(false)
  })

  test('L1053 a replaced entry and its replacement share one block', async () => {
    const first = await open(COMP, '1/a')
    await put(COMP, first, 10, live('first'))
    await put(COMP, first, 30, ended('first', 30, 'REPLACED'))
    const second = await open(COMP, '1/a')
    await put(COMP, second, 30, live('second'))

    expect(isDeleted(await at(COMP, first, 29))).toBe(false)
    expect(isDeleted(await at(COMP, first, 30))).toBe(true)
    expect(isDeleted(await at(COMP, second, 30))).toBe(false)
    expect(await at(COMP, second, 29)).toBeNull()
    expect((await store.list(db, COMP, {}, 30, page)).map((v) => v.entryId)).toEqual([second])
    expect((await store.list(db, COMP, { includeDeleted: true }, 30, page)).map((v) => v.entryId)).toEqual([
      first,
      second,
    ])
    expect((await store.list(db, COMP, {}, 29, page)).map((v) => v.entryId)).toEqual([first])
  })

  test('L391 a participation deposit created again after it was emptied is a new row', async () => {
    const ids: number[] = []
    for (const [created, emptied] of [
      [10, 20],
      [30, 40],
    ]) {
      const id = await open(COMP, '7/3/HOLDER')
      await put(COMP, id, created, live('deposit'))
      await put(COMP, id, emptied, ended('deposit', emptied, 'EMPTIED'))
      ids.push(id)
    }

    expect(new Set(ids).size).toBe(2)
    expect((await at(COMP, ids[0], 25))?.fields.end_reason).toBe('EMPTIED')
    expect(isDeleted(await at(COMP, ids[1], 35))).toBe(false)
  })

  test('L391 distinct keys never share a row', async () => {
    const a = await open(COMP, '1/a')
    const b = await open(COMP, '1/b')
    await put(COMP, a, 10, live('a'))
    await put(COMP, b, 10, live('b'))

    expect(await store.liveKey(db, COMP, '1/a')).toBe(a)
    expect(await store.liveKey(db, COMP, '1/b')).toBe(b)
  })

  test('L391 (ruling) the counter continues from the highest row id after a restart of the store', async () => {
    const a = await open(COMP, '1/a')
    await put(COMP, a, 10, live('a'))
    const b = await open(COMP, '1/b')
    await put(COMP, b, 10, live('b'))
    const again = await under.createStore(db)

    expect(await db.transaction((trx) => again.newEntry(trx, COMP, '1/c'))).toBe(3)
  })
})
