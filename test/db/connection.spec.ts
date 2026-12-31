import { afterAll, describe, expect, test } from '@jest/globals'
import knex from '../../src/common/utils/db_connection'

describe('test database', () => {
  afterAll(async () => {
    await knex.destroy()
  })

  test('answers on the configured test connection', async () => {
    const { rows } = await knex.raw('SELECT current_database() AS name')

    expect(rows[0].name).toBe((knex.client.config.connection as { database: string }).database)
  })

  test.each([
    '9223372036854775807',
    '10000000000000001',
    '-9223372036854775808',
  ])('int8 %s round-trips exactly as a string', async (value) => {
    const { rows } = await knex.raw('SELECT ?::bigint AS v, (?::bigint)::text AS t', [value, value])

    expect(rows[0].v).toBe(value)
    expect(rows[0].t).toBe(value)
  })

  test('count(*) comes back as a string', async () => {
    const { rows } = await knex.raw('SELECT count(*) AS n FROM (SELECT 1) s')

    expect(rows[0].n).toBe('1')
  })
})
