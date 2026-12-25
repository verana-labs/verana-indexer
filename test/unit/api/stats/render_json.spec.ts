import { serialize } from '../../../../src/api/framework/envelope'
import { renderStatsJson, renderStatsText } from '../../../../src/api/stats/shared'
import { cumulativeColumn, deltaColumn, STAT_METRICS } from '../../../../src/modules/stats/metrics'

function raw(entityType: string, fill: (decimal: boolean, n: number) => string): Record<string, string> {
  const out: Record<string, string> = {
    id: '42',
    granularity: 'HOUR',
    bucket_ns: '1767225600000000000',
    entity_type: entityType,
    entity_id: entityType === 'GLOBAL' ? '0' : '7',
  }
  STAT_METRICS.forEach((m, i) => {
    out[cumulativeColumn(m.name)] = fill(m.decimal, i)
    out[deltaColumn(m.name)] = fill(m.decimal, i + 1)
  })
  return out
}

describe('renderStatsJson', () => {
  const fills: [string, (decimal: boolean, n: number) => string][] = [
    ['zero', () => '0'],
    ['small', (d, n) => String(n * 3)],
    ['negative', (d, n) => String(-(n + 1) * 1000)],
    ['large decimals', (d, n) => (d ? `${n + 1}123456789012345678901` : String(n))],
    ['fractions', (d, n) => (d ? String(n + 5) : '9007199254740991')],
  ]

  it.each(fills)('matches the serialized object for %s', (_n, fill) => {
    for (const type of ['ECOSYSTEM', 'GLOBAL', 'CORPORATION']) {
      const r = raw(type, fill)
      expect(renderStatsJson(r)).toBe(serialize(renderStatsText(r)))
    }
  })

  it('rejects a counter above the safe integers like the serializer', () => {
    const r = raw('ECOSYSTEM', (d) => (d ? '1' : '9007199254740993'))
    expect(() => renderStatsJson(r)).toThrow(/is not a safe value/)
    expect(() => serialize(renderStatsText(r))).toThrow(/is not a safe value/)
  })
})
