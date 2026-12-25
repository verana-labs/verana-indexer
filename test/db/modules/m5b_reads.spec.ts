import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { writeMetricRows } from '../../../src/core/metrics/metric_set'
import { persistedFields } from '../../../src/core/store/entity_table'
import type { EntityDef, Fields } from '../../../src/core/types'
import { readEntryParticipationMetrics, readMetrics } from '../../../src/modules/ac/derived'
import { PARTICIPATION_KEY_KIND, participationKeyIds } from '../../../src/modules/stats/participation_key'
import { PARTICIPATION_TRUST_DEPOSIT } from '../../../src/modules/td/participation'
import { TRUST_DEPOSIT } from '../../../src/modules/td/trust_deposit'
import { VERIFIABLE_SERVICE } from '../../../src/modules/vs/entities'
import { openTestDb, type TestDb } from '../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openTestDb({}, [PARTICIPATION_TRUST_DEPOSIT, TRUST_DEPOSIT, VERIFIABLE_SERVICE])
})
afterEach(async () => {
  await t.close()
})

function _blankRow(def: EntityDef, set: Fields): Fields {
  const blank: Record<string, unknown> = {
    int8: 0n,
    int4: 0,
    bool: false,
    text: '',
    'int8[]': [],
    'text[]': [],
    numeric: '0',
  }
  const out: Fields = {}
  if (persistedFields(def).some((f) => f.name === 'modified')) out.modified = 0n
  for (const f of persistedFields(def)) if (f.kind === 'stored' && f.nullable !== true) out[f.name] = blank[f.sql] ?? ''
  return { ...out, ...set }
}

const BIG = BigInt(10) ** BigInt(20)

describe('the counter read', () => {
  const ref = (kind: string, id: number, metric: string) => ({ kind, id, metric })

  async function seedLog(): Promise<void> {
    await t.db.transaction(async (trx) => {
      await writeMetricRows(trx, 5, [
        { ref: ref('ECOSYSTEM', 1, 'accreditations'), delta: 3 },
        { ref: ref('ECOSYSTEM', 1, 'accreditations_issuer'), delta: 2 },
        { ref: ref('ECOSYSTEM', 2, 'accreditations'), delta: 1 },
      ])
      await writeMetricRows(trx, 9, [
        { ref: ref('ECOSYSTEM', 1, 'accreditations'), delta: -1 },
        { ref: ref('ECOSYSTEM', 1, 'tu'), delta: BIG },
      ])
    })
  }

  test('a past height reads the last row at or below it, the head reads the current table, a metric with no row is 0', async () => {
    await seedLog()
    const q = { kind: 'ECOSYSTEM', ids: [1, 2, 3], metrics: ['accreditations', 'accreditations_issuer', 'tu'] }
    const at = async (height: number, head: boolean) => {
      const out = await readMetrics(t.db, q, height, head)
      return [...out.entries()].map(([id, m]) => [id, ...q.metrics.map((x) => m.get(x))])
    }
    const zero = BigInt(0)
    expect(await at(4, false)).toEqual([
      [1, zero, zero, zero],
      [2, zero, zero, zero],
      [3, zero, zero, zero],
    ])
    expect(await at(8, false)).toEqual([
      [1, BigInt(3), BigInt(2), zero],
      [2, BigInt(1), zero, zero],
      [3, zero, zero, zero],
    ])
    const head = [
      [1, BigInt(2), BigInt(2), BIG],
      [2, BigInt(1), zero, zero],
      [3, zero, zero, zero],
    ]
    expect(await at(9, false)).toEqual(head)
    expect(await at(9, true)).toEqual(head)
    expect(await at(40, false)).toEqual(head)
  })

  test('no ids or no metrics read nothing', async () => {
    expect((await readMetrics(t.db, { kind: 'GLOBAL', ids: [], metrics: ['tu'] }, 3, true)).size).toBe(0)
    expect((await readMetrics(t.db, { kind: 'GLOBAL', ids: [0], metrics: [] }, 3, true)).get(0)?.size).toBe(0)
  })

  test('every entry of a participation key reads the key value, the deleted ones and later ones too', async () => {
    await t.db.transaction(async (trx) => {
      const ids = await participationKeyIds(trx, [
        { vsId: 7, schemaId: 3, role: 'ISSUER' },
        { vsId: 8, schemaId: 3, role: 'HOLDER' },
      ])
      const k1 = ids.get('7/3/ISSUER') as number
      await writeMetricRows(trx, 5, [
        { ref: ref(PARTICIPATION_KEY_KIND, k1, 'tu'), delta: BIG },
        { ref: ref(PARTICIPATION_KEY_KIND, k1, 'ecosystem_slash_events'), delta: 2 },
      ])
      await writeMetricRows(trx, 9, [{ ref: ref(PARTICIPATION_KEY_KIND, k1, 'tu'), delta: -BIG / BigInt(4) }])
    })
    const entries = [
      { id: 1, vsId: 7, schemaId: 3, role: 'ISSUER' },
      { id: 4, vsId: 7, schemaId: 3, role: 'ISSUER' },
      { id: 2, vsId: 8, schemaId: 3, role: 'HOLDER' },
      { id: 3, vsId: 9, schemaId: 3, role: 'ISSUER' },
    ]
    const metrics = ['tu', 'ecosystem_slash_events']
    const read = async (h: number, head: boolean) =>
      [...(await readEntryParticipationMetrics(t.db, entries, metrics, h, head)).entries()].map(([id, m]) => [
        id,
        m.get('tu'),
        m.get('ecosystem_slash_events'),
      ])
    const zero = BigInt(0)
    expect(await read(6, false)).toEqual([
      [1, BIG, BigInt(2)],
      [4, BIG, BigInt(2)],
      [2, zero, zero],
      [3, zero, zero],
    ])
    expect(await read(9, true)).toEqual([
      [1, (BIG * BigInt(3)) / BigInt(4), BigInt(2)],
      [4, (BIG * BigInt(3)) / BigInt(4), BigInt(2)],
      [2, zero, zero],
      [3, zero, zero],
    ])
  })
})
