import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { expandItems, itemOfRow } from '../../src/api/indexer/indexer_event'
import { filterCondition, matches, NO_RESOLUTION, type RoutedItem, routedOfRow } from '../../src/api/indexer/selection'
import { vsRoutingResolver } from '../../src/api/verifiable-service/routing'
import { loadRegistry } from '../../src/core/registry'
import { replayRecordings } from '../../src/scripts/replay'
import { openTestDb, type TestDb } from '../db/core/harness'
import { RECORDING_SETS } from '../helper/recordings'

// Network scope is no entry and no corporation (L1441): a corporation without an entry does not put its events in it
const full = (item: RoutedItem): boolean => item.vsIds.length === 0 && !item.corpAll

describe.each(RECORDING_SETS)('network scope over the recording %s', (_name, dir) => {
  let t: TestDb
  let rows: Record<string, unknown>[]

  beforeAll(async () => {
    const registry = await loadRegistry()
    t = await openTestDb({}, [...registry.entities.values()].flat())
    const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))
    const results = await replayRecordings({ db: t.db, registry, files })
    if (results.some((r) => r.status !== 'done')) throw new Error('the replay did not finish')
    rows = (await t.db('activity_items').orderBy('id')) as Record<string, unknown>[]
  }, 600000)

  afterAll(async () => {
    await t?.close()
  })

  test('the reduced predicate equals the full expansion for every event', () => {
    const routed = rows.map(routedOfRow)
    const differ = routed.filter((r) => matches(r, { network: true }, NO_RESOLUTION) !== full(r))
    expect(differ.map((r) => r.id)).toEqual([])
    expect(routed.filter((r) => full(r)).length).toBeGreaterThan(0)
    expect(routed.filter((r) => r.corpAll).length).toBeGreaterThan(0)
  })

  test('the served network flag of the expansion agrees', async () => {
    const items = rows.map(itemOfRow)
    const expanded = await expandItems(t.db, items, [vsRoutingResolver])
    const differ = items.filter(
      (i) =>
        ((expanded.get(i.id)?.vsIds.length ?? 0) === 0 && !i.routing.corpAll) !==
        matches(routedOfRow(rows[items.indexOf(i)]), { network: true })
    )
    expect(differ.map((i) => i.id)).toEqual([])
  })

  test('the SQL selection equals the full expansion', async () => {
    const condition = filterCondition({ network: true }, NO_RESOLUTION)
    expect(condition).not.toBeNull()
    const picked = (await t
      .db('activity_items')
      .whereRaw(condition?.sql ?? 'false', (condition?.bindings ?? []) as never)
      .orderBy('id')
      .select('id')) as { id: string }[]
    const expected = rows
      .map(routedOfRow)
      .filter((r) => full(r))
      .map((r) => r.id)
    expect(picked.map((r) => String(r.id))).toEqual(expected)
  })
})
