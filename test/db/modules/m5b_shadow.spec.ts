import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { addAccreditationFlips } from '../../../src/modules/_stats/walk'
import { insertSeedClosure } from '../../../src/modules/ac/closure'
import { refreshExcludedAbove } from '../../../src/modules/ac/derived/u1_sync'
import { type NewShadowRow, upsertShadowRows } from '../../helper/m5b_shadow'
import { openTestDb, type TestDb } from '../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openTestDb({}, [])
})
afterEach(async () => {
  await t.close()
})

const SEC = BigInt(1_000_000_000)
const T = BigInt(1764597200) * SEC
const ROLES = ['ISSUER', 'VERIFIER', 'ISSUER_GRANTOR', 'HOLDER']

type Node = NewShadowRow

const isOpen = (n: Node): boolean =>
  n.live !== false &&
  n.effective_from !== null &&
  n.effective_from !== undefined &&
  n.effective_from <= T &&
  (n.effective_until === null || n.effective_until === undefined || n.effective_until > T)

const seed = async (nodes: Node[]): Promise<void> => {
  await t.db.transaction(async (trx) => {
    await upsertShadowRows(
      trx,
      nodes.map((n) => ({ ...n, shadow_recognized: isOpen(n) }))
    )
    await insertSeedClosure(
      trx,
      nodes.map((n) => ({ id: n.entry_id, validatorId: n.validator_accreditation_id }))
    )
  })
}

describe('excluded_above of the entries added after their ancestors', () => {
  test('a deleted ancestor still contributes, and the entry own flags are not part of its excluded_above', async () => {
    const base = { ecosystem_id: 1, schema_id: 1, role: 'ISSUER', effective_from: T - SEC }
    await seed([
      {
        ...base,
        entry_id: 1,
        vs_id: 1,
        corporation_id: 1,
        validator_accreditation_id: null,
        live: false,
        corporation_excluded: true,
      },
      { ...base, entry_id: 2, vs_id: 2, corporation_id: 2, validator_accreditation_id: 1, corporation_excluded: true },
    ])
    expect(await t.db.transaction((trx) => refreshExcludedAbove(trx, [1, 2], []))).toBe(1)
    const rows = (await t.db('accreditation_shadow').orderBy('entry_id').select()) as Record<string, unknown>[]
    expect(rows.map((r) => [r.entry_id, r.shadow_excluded_above])).toEqual([
      ['1', false],
      ['2', true],
    ])
  })

  test('refreshExcludedAbove settles entries added after their ancestors, and the same call again changes nothing', async () => {
    const base = { ecosystem_id: 1, schema_id: 1, role: 'ISSUER', effective_from: T - SEC, corporation_id: 1 }
    await seed([{ ...base, entry_id: 1, vs_id: 1, validator_accreditation_id: null, corporation_excluded: true }])
    await seed([{ ...base, entry_id: 2, vs_id: 2, corporation_id: 2, validator_accreditation_id: 1 }])
    expect(await t.db.transaction((trx) => refreshExcludedAbove(trx, [2], []))).toBe(1)
    expect(await t.db.transaction((trx) => refreshExcludedAbove(trx, [2], []))).toBe(0)
    expect(
      ((await t.db('accreditation_shadow').where('entry_id', '2').first()) as Record<string, unknown>)
        .shadow_excluded_above
    ).toBe(true)
  })

  test('the entries below a flipped one are read through the closure', async () => {
    const base = { ecosystem_id: 1, schema_id: 1, role: 'ISSUER', effective_from: T - SEC, corporation_id: 1 }
    await seed([
      { ...base, entry_id: 1, vs_id: 1, validator_accreditation_id: null, corporation_excluded: true },
      { ...base, entry_id: 2, vs_id: 2, validator_accreditation_id: 1 },
      { ...base, entry_id: 3, vs_id: 3, validator_accreditation_id: 2 },
    ])
    expect(await t.db.transaction((trx) => refreshExcludedAbove(trx, [], [1]))).toBe(2)
  })
})

describe('10,000 entries', () => {
  const N = 10000

  // entry n has the validator floor((n - 2) / 3) + 1: a ternary tree, depth 9 at the last entry; the root belongs to
  // corporation 1 and every other entry to corporation 2
  const big = (): Node[] =>
    Array.from({ length: N }, (_, i) => {
      const id = i + 1
      return {
        entry_id: id,
        vs_id: id,
        schema_id: 1 + (id % 4),
        role: ROLES[id % 4],
        ecosystem_id: 1,
        corporation_id: id === 1 ? 1 : 2,
        validator_accreditation_id: id === 1 ? null : Math.floor((id - 2) / 3) + 1,
        effective_from: T - SEC,
        live: true,
      }
    })

  test('the counter deltas of 10,000 flipped entries are one statement and equal the walk of the closure', async () => {
    const nodes = big()
    await seed(nodes)
    const height = 7
    const start = Date.now()
    const written = await t.db.transaction((trx) =>
      addAccreditationFlips(trx, height, { sql: `SELECT entry_id, 1 FROM accreditation_shadow` })
    )
    console.info(`m5b counter flip of ${N} entries: ${Date.now() - start} ms, ${written} keys`)
    const expected = new Map<string, bigint>()
    const bump = (kind: string, id: number, metric: string) => {
      const k = `${kind}/${id}/${metric}`
      expected.set(k, (expected.get(k) ?? BigInt(0)) + BigInt(1))
    }
    for (const n of nodes) {
      const keys: [string, number][] = [
        ['CREDENTIAL_SCHEMA', n.schema_id],
        ['ECOSYSTEM', n.ecosystem_id],
        ['CORPORATION', n.corporation_id],
        ['VERIFIABLE_SERVICE', n.vs_id],
        ['GLOBAL', 0],
      ]
      for (let a = n.validator_accreditation_id; a !== null; a = nodes[a - 1].validator_accreditation_id)
        keys.push(['ACCREDITATION', a])
      for (const [kind, id] of keys) {
        bump(kind, id, 'accreditations')
        bump(kind, id, `accreditations_${(n.role as string).toLowerCase()}`)
      }
    }
    const rows = (await t.db('entity_metric_changes').select('kind', 'id', 'metric', 'height', 'value')) as {
      kind: string
      id: string
      metric: string
      height: string
      value: string
    }[]
    expect(rows).toHaveLength(expected.size)
    expect(written).toBe(expected.size)
    for (const r of rows) {
      expect(r.height).toBe(String(height))
      expect(BigInt(r.value)).toBe(expected.get(`${r.kind}/${r.id}/${r.metric}`))
    }
    const global = rows.find((r) => r.kind === 'GLOBAL' && r.metric === 'accreditations')
    expect(global?.value).toBe(String(N))
    const current = await t.db('entity_metric_current').count('* as n').first()
    expect(Number((current as { n: string }).n)).toBe(expected.size)
  }, 180000)
})
