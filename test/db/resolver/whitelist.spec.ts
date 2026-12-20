import path from 'node:path'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { ecsWhitelistAt, syncEcsWhitelist } from '../../../src/resolver/whitelist'
import { openEmptyDb } from '../core/harness'

let t: Awaited<ReturnType<typeof openEmptyDb>>

beforeEach(async () => {
  t = await openEmptyDb()
  await (await import(path.join(process.cwd(), 'src', 'migrations', 'v5_core_002_resolver'))).up(t.db)
})
afterEach(async () => {
  await t.close()
})

describe('ECS whitelist versions', () => {
  test('no version before the first one', async () => {
    expect(await ecsWhitelistAt(t.db, 100)).toBeNull()
  })

  test('the version in force at a height is the last one that started at or before it', async () => {
    expect(await syncEcsWhitelist(t.db, ['did:web:a'], 1)).toBe(true)
    expect(await syncEcsWhitelist(t.db, ['did:web:a'], 5)).toBe(false)
    expect(await syncEcsWhitelist(t.db, ['did:web:b', 'did:web:a'], 8)).toBe(true)
    expect(await ecsWhitelistAt(t.db, 7)).toEqual({ dids: ['did:web:a'], fromHeight: 1 })
    expect(await ecsWhitelistAt(t.db, 8)).toEqual({ dids: ['did:web:a', 'did:web:b'], fromHeight: 8 })
    expect(await ecsWhitelistAt(t.db, 99)).toEqual({ dids: ['did:web:a', 'did:web:b'], fromHeight: 8 })
  })

  test('a start that processed no block with the previous version replaces it', async () => {
    await syncEcsWhitelist(t.db, ['did:web:a'], 1)
    await syncEcsWhitelist(t.db, ['did:web:b'], 6)
    await syncEcsWhitelist(t.db, ['did:web:c'], 6)
    expect(await t.db('ecs_whitelist_version').orderBy('from_height').select('from_height', 'dids')).toEqual([
      { from_height: '1', dids: ['did:web:a'] },
      { from_height: '6', dids: ['did:web:c'] },
    ])
  })

  test('the empty list is a version too', async () => {
    await syncEcsWhitelist(t.db, ['did:web:a'], 1)
    await syncEcsWhitelist(t.db, [], 4)
    expect(await ecsWhitelistAt(t.db, 4)).toEqual({ dids: [], fromHeight: 4 })
  })
})
