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
    expect(await syncEcsWhitelist(t.db, ['1'], 1)).toBe(true)
    expect(await syncEcsWhitelist(t.db, ['1'], 5)).toBe(false)
    expect(await syncEcsWhitelist(t.db, ['10', '1'], 8)).toBe(true)
    expect(await ecsWhitelistAt(t.db, 7)).toEqual({ ecosystemIds: ['1'], fromHeight: 1 })
    expect(await ecsWhitelistAt(t.db, 8)).toEqual({ ecosystemIds: ['1', '10'], fromHeight: 8 })
    expect(await ecsWhitelistAt(t.db, 99)).toEqual({ ecosystemIds: ['1', '10'], fromHeight: 8 })
  })

  test('a start that processed no block with the previous version replaces it', async () => {
    await syncEcsWhitelist(t.db, ['1'], 1)
    await syncEcsWhitelist(t.db, ['2'], 6)
    await syncEcsWhitelist(t.db, ['3'], 6)
    expect(await t.db('ecs_whitelist_version').orderBy('from_height').select('from_height', 'ecosystem_ids')).toEqual([
      { from_height: '1', ecosystem_ids: ['1'] },
      { from_height: '6', ecosystem_ids: ['3'] },
    ])
  })

  test('the empty list is a version too', async () => {
    await syncEcsWhitelist(t.db, ['1'], 1)
    await syncEcsWhitelist(t.db, [], 4)
    expect(await ecsWhitelistAt(t.db, 4)).toEqual({ ecosystemIds: [], fromHeight: 4 })
  })
})
