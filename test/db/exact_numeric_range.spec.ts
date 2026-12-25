import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import knex from '../../src/common/utils/db_connection'
import { applyExactRangeToQuery } from '../../src/common/utils/exact_numeric_range'

const ABOVE_2_53 = '250000000000000000123'
const NEIGHBOUR_BELOW = '250000000000000000000'
const BIGINT_BOUNDARY = '9007199254740993'

describe('against postgres', () => {
  const TABLE = 'exact_numeric_range_probe'

  beforeAll(async () => {
    await knex.schema.dropTableIfExists(TABLE)
    await knex.schema.createTable(TABLE, (table) => {
      table.bigInteger('id')
      table.specificType('weight', 'NUMERIC(38,0)')
      table.bigInteger('verified')
    })
    await knex(TABLE).insert([
      { id: 1, weight: NEIGHBOUR_BELOW, verified: '9007199254740992' },
      { id: 2, weight: ABOVE_2_53, verified: BIGINT_BOUNDARY },
    ])
  })

  afterAll(async () => {
    await knex.schema.dropTableIfExists(TABLE)
    await knex.destroy()
  })

  test('a numeric column round-trips as an exact string', async () => {
    const row = await knex(TABLE).where('id', 2).first()

    expect(typeof row.weight).toBe('string')
    expect(row.weight).toBe(ABOVE_2_53)
  })

  test('a bigint column round-trips as an exact string', async () => {
    const row = await knex(TABLE).where('id', 2).first()

    expect(row.id).toBe('2')
    expect(row.verified).toBe(BIGINT_BOUNDARY)
  })

  test('the value survives the subquery-plus-star shape the list endpoints use', async () => {
    const ranked = knex(TABLE)
      .select('*', knex.raw('ROW_NUMBER() OVER (PARTITION BY id ORDER BY id DESC) as rn'))
      .as('ranked')
    const row = await knex.from(ranked).where('rn', 1).andWhere('id', 2).first()

    expect(row.weight).toBe(ABOVE_2_53)
  })

  test('min bound does not produce the false positive a JS number would', async () => {
    const rows = await applyExactRangeToQuery(knex(TABLE), 'weight', ABOVE_2_53, undefined).orderBy('id')

    expect(rows.map((r: any) => r.id)).toEqual(['2'])
  })

  test('filters a bigint column past 2^53 exactly', async () => {
    const rows = await applyExactRangeToQuery(knex(TABLE), 'verified', BIGINT_BOUNDARY, undefined).orderBy('id')

    expect(rows.map((r: any) => r.id)).toEqual(['2'])
  })

  test('max bound is exclusive and exact', async () => {
    const rows = await applyExactRangeToQuery(knex(TABLE), 'weight', undefined, ABOVE_2_53).orderBy('id')

    expect(rows.map((r: any) => r.id)).toEqual(['1'])
  })

  test('an empty half-open range returns nothing', async () => {
    const rows = await applyExactRangeToQuery(knex(TABLE), 'weight', ABOVE_2_53, ABOVE_2_53)

    expect(rows).toEqual([])
  })
})
