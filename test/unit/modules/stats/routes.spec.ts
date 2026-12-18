import { describe, expect, test } from '@jest/globals'
import { parseRequest } from '../../../../src/api/framework/route'
import routes from '../../../../src/modules/stats/routes'

const [get, range, count, snapshot, active] = routes

const query = (text: string): Map<string, string> =>
  new Map(text === '' ? [] : text.split('&').map((p) => p.split('=') as [string, string]))
const parse = (route: (typeof routes)[number], text: string) => parseRequest(route, query(text), null).params
const FROM = 'timestamp_from=2026-12-16T10:00:00Z'
const UNTIL = 'timestamp_until=2026-12-16T12:00:00Z'

describe('statistics routes', () => {
  test('the five paths and the registry objects they answer with', () => {
    expect(routes.map((r) => [r.path, r.response])).toEqual([
      ['/v5/stats/get', 'StatsEntry'],
      ['/v5/stats/stats', 'StatsResponse'],
      ['/v5/stats/count-accreditations', 'CountAccreditations'],
      ['/v5/stats/snapshot', 'StatsSnapshot'],
      ['/v5/stats/most-active', 'MostActiveEntities'],
    ])
  })

  test('Get Stats takes an id or the key parts; ids are decimal strings, enums are upper-case names', () => {
    expect(parse(get, 'id=12').id).toBe(BigInt(12))
    expect(parse(get, 'granularity=HOUR&timestamp=2026-12-16T10:00:00Z&entity_type=GLOBAL')).toMatchObject({
      granularity: 'HOUR',
      timestamp: BigInt(Date.parse('2026-12-16T10:00:00Z')) * BigInt(1_000_000),
    })
    for (const q of [
      'id=01',
      'id=-1',
      'id=1.5',
      'id=18446744073709551616',
      'granularity=hour',
      'granularity=1',
      'entity_type=0',
      'foo=1',
      'limit=1',
    ]) {
      expect(() => parse(get, q)).toThrow()
    }
  })

  test('Get Stats Range needs the range and the type; the result type defaults to both', () => {
    expect(parse(range, `${FROM}&${UNTIL}&entity_type=GLOBAL`).result_type).toBe('BUCKETS_AND_TOTAL')
    expect(parse(range, `${FROM}&${UNTIL}&entity_type=ECOSYSTEM&entity_ids=3,1,3`).entity_ids).toEqual([
      BigInt(3),
      BigInt(1),
      BigInt(3),
    ])
    for (const q of [
      `${UNTIL}&entity_type=GLOBAL`,
      `${FROM}&entity_type=GLOBAL`,
      `${FROM}&${UNTIL}`,
      `${FROM}&${UNTIL}&entity_type=GLOBAL&result_type=total`,
      `${FROM}&${UNTIL}&entity_type=ECOSYSTEM&entity_ids=1,x`,
      `${FROM}&${UNTIL}&entity_type=ECOSYSTEM&entity_ids=01`,
      `timestamp_from=2026-12-16T10:00:00%2B01:00&${UNTIL}&entity_type=GLOBAL`,
      `timestamp_from=2026-12-16&${UNTIL}&entity_type=GLOBAL`,
      `${FROM}&${UNTIL}&entity_type=GLOBAL&sort=id`,
      `${FROM}&${UNTIL}&entity_type=GLOBAL&cursor=a`,
    ]) {
      expect(() => parse(range, q)).toThrow()
    }
  })

  test('Count Accreditations defaults the role to ANY, Snapshot the type to GLOBAL', () => {
    expect(parse(count, 'entity_type=GLOBAL').role).toBe('ANY')
    expect(parse(count, 'entity_type=GLOBAL&role=HOLDER').role).toBe('HOLDER')
    expect(() => parse(count, 'entity_type=GLOBAL&role=holder')).toThrow()
    expect(() => parse(count, 'entity_type=GLOBAL&role=')).toThrow()
    expect(() => parse(count, '')).toThrow()
    expect(parse(snapshot, '').entity_type).toBe('GLOBAL')
    expect(() => parse(snapshot, 'role=ANY')).toThrow()
  })

  test('Most Active takes four types, a limit from 1 to 100 and no paging keys', () => {
    expect(parse(active, 'entity_type=CORPORATION').limit).toBe(6)
    expect(parse(active, 'entity_type=CORPORATION&limit=100').limit).toBe(100)
    for (const q of [
      '',
      'entity_type=GLOBAL',
      'entity_type=ACCREDITATION',
      'entity_type=CORPORATION&limit=0',
      'entity_type=CORPORATION&limit=101',
    ]) {
      expect(() => parse(active, q)).toThrow()
    }
    for (const key of ['sort', 'min_id', 'max_id', 'cursor']) {
      expect(() => parse(active, `entity_type=CORPORATION&${key}=1`)).toThrow(/unknown parameter/)
    }
  })
})
