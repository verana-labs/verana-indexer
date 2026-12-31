import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { block, insertVersion, ns, ref, SEC } from '../../helper/stats_fixture'
import { keysOutsideSpec } from '../../helper/stats_keys'
import { oracleDifferences } from '../../helper/stats_oracle'
import { openApplierDb } from '../core/apply/helpers'
import type { TestDb } from '../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openApplierDb()
})
afterEach(async () => {
  await t.close()
})

const at = ns('2026-12-16T10:00:00Z')

describe('the closed-world check of the statistics keys', () => {
  test('keys the table allows pass, the children counters of an entry are not statistics', async () => {
    await block(t, 1, at, () => {
      t.metrics.add(ref('GLOBAL', 0, 'corporations'), 1)
      t.metrics.add(ref('ECOSYSTEM', 3, 'active_schemas'), 1)
      t.metrics.add(ref('PARTICIPATION_KEY', 2, 'ecosystem_slashed_tu'), 5)
      t.metrics.add(ref('ACCREDITATION', 9, 'children'), 1)
    })
    expect(await keysOutsideSpec(t.db)).toEqual([])
  })

  test('a key outside the table is named, in the log and in the current table', async () => {
    await block(t, 1, at, () => {
      t.metrics.add(ref('CORPORATION', 4, 'active_ecosystems'), 1)
      t.metrics.add(ref('ECOSYSTEM', 3, 'network_slash_events'), 1)
      t.metrics.add(ref('VERIFIABLE_SERVICE', 7, 'fiat_value'), 1)
    })
    expect((await keysOutsideSpec(t.db)).sort()).toEqual([
      'entity_metric_changes: CORPORATION/active_ecosystems',
      'entity_metric_changes: ECOSYSTEM/network_slash_events',
      'entity_metric_changes: VERIFIABLE_SERVICE/fiat_value',
      'entity_metric_current: CORPORATION/active_ecosystems',
      'entity_metric_current: ECOSYSTEM/network_slash_events',
      'entity_metric_current: VERIFIABLE_SERVICE/fiat_value',
    ])
  })

  test('a network key with an id is named', async () => {
    await block(t, 1, at, () => t.metrics.add(ref('GLOBAL', 5, 'corporations'), 1))
    expect(await keysOutsideSpec(t.db)).toEqual([
      'entity_metric_changes: GLOBAL/corporations with an id',
      'entity_metric_current: GLOBAL/corporations with an id',
    ])
  })

  test('the oracle names a corporation the entity tables hold and the log does not, and an accreditation count', async () => {
    await block(t, 1, at, () => undefined)
    await insertVersion(t.db, 'corporation_v', 1, 1, {})
    expect(await oracleDifferences(t.db, 1)).toEqual(['GLOBAL/0/corporations: oracle 1, log 0'])
    await block(t, 2, at + SEC, () => t.metrics.add(ref('GLOBAL', 0, 'corporations'), 1))
    expect(await oracleDifferences(t.db, 2)).toEqual([])
    await block(t, 3, at + SEC * BigInt(2), () => t.metrics.add(ref('GLOBAL', 0, 'accreditations_issuer'), 1))
    expect(await oracleDifferences(t.db, 3)).toEqual(['GLOBAL/0/accreditations_issuer: oracle 0, log 1'])
  })
})
