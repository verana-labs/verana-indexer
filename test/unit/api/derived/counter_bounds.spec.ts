import { describe, expect, test } from '@jest/globals'
import {
  counterBoundParams,
  metricSql,
  participationKeyOf,
  whereCounterBounds,
} from '../../../../src/api/derived/counter_bounds'

const names = (o: { participations: boolean }): string[] => counterBoundParams(o).map((p) => p.name)

describe('C20 the parameters of the counter bounds', () => {
  test('a list of ecosystems or schemas has the pairs of accreditations, participations, tu and slash events', () => {
    const n = names({ participations: true })
    for (const base of [
      'accreditations',
      'accreditations_ecosystem',
      'accreditations_issuer_grantor',
      'accreditations_issuer',
      'accreditations_verifier_grantor',
      'accreditations_verifier',
      'accreditations_holder',
      'participations',
      'tu',
      'ecosystem_slash_events',
    ]) {
      expect(n).toContain(`min_${base}`)
      expect(n).toContain(`max_${base}`)
    }
    expect(n).toHaveLength(20)
  })

  test('there is no per-role pair of participations, and a list of accreditations has no participations pair', () => {
    expect(names({ participations: true }).filter((x) => x.includes('participations_'))).toEqual([])
    expect(names({ participations: false }).filter((x) => x.includes('participations'))).toEqual([])
  })
})

describe('C20 the read of a metric', () => {
  test('the head reads the current table and a past block the last log row at or below it', () => {
    const head = metricSql('ECOSYSTEM', 'v.entry_id', 'tu', 9, true)
    expect(head.text).toContain('entity_metric_current')
    expect(head.bindings).toEqual(['ECOSYSTEM', 'tu'])
    const past = metricSql('ECOSYSTEM', 'v.entry_id', 'tu', 9, false)
    expect(past.text).toContain('entity_metric_changes')
    expect(past.text).toContain('ORDER BY c.height DESC LIMIT 1')
    expect(past.bindings).toEqual(['ECOSYSTEM', 'tu', '9'])
  })

  test('a key without a row reads 0', () => {
    expect(metricSql('GLOBAL', '0', 'tu', 1, true).text).toMatch(/^COALESCE\(.*, 0\)$/)
  })

  test('the participation key of an accreditation row is looked up by its three columns', () => {
    expect(participationKeyOf('a')).toBe(
      '(SELECT k.id FROM participation_metric_keys k WHERE k.vs_id = a.vs_id AND k.schema_id = a.schema_id AND k.role = a.role)'
    )
  })
})

describe('C20 the bounds of a request', () => {
  const run = (scope: Parameters<typeof whereCounterBounds>[1], params: Record<string, unknown>) => {
    const out: { sql: string; bindings: unknown[] }[] = []
    whereCounterBounds({ whereRaw: (sql, bindings) => out.push({ sql, bindings }) }, scope, 5, true, params)
    return out
  }

  test('a lower bound is inclusive and an upper bound exclusive', () => {
    const [lo, hi] = run(
      { kind: 'ECOSYSTEM', idColumn: 'v.entry_id' },
      { min_accreditations: 2, max_accreditations: 9 }
    )
    expect(lo.sql).toMatch(/>= \?::numeric$/)
    expect(lo.bindings.at(-1)).toBe('2')
    expect(hi.sql).toMatch(/< \?::numeric$/)
    expect(hi.bindings.at(-1)).toBe('9')
  })

  test('tu is compared in units of 10^-18', () => {
    const [lo] = run({ kind: 'ECOSYSTEM', idColumn: 'v.entry_id' }, { min_tu: { scaled: 1500000000000000000n } })
    expect(lo.bindings.at(-1)).toBe('1500000000000000000')
  })

  test('no bound adds no condition', () => {
    expect(run({ kind: 'ECOSYSTEM', idColumn: 'v.entry_id' }, {})).toEqual([])
  })

  test('tu and slash events of an accreditation are read under its participation key', () => {
    const scope = {
      kind: 'ACCREDITATION',
      idColumn: 'a.entry_id',
      participation: { kind: 'PARTICIPATION_KEY', idColumn: participationKeyOf('a') },
    }
    const [acc, tu] = run(scope, { min_tu: { scaled: 1n }, min_accreditations: 1 })
    expect(tu.bindings[0]).toBe('PARTICIPATION_KEY')
    expect(acc.bindings[0]).toBe('ACCREDITATION')
  })
})
