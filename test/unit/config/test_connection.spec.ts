import { describe, expect, test } from '@jest/globals'
import { buildTestConnection } from '../../../src/knexfile'

describe('buildTestConnection', () => {
  test('keeps the POSTGRES_* values and localhost when no TEST_DB_* is set', () => {
    const connection = buildTestConnection({})

    expect(connection.host).toBe('localhost')
    expect(connection.user).toBe(process.env.POSTGRES_USER)
    expect(connection.database).toBe(process.env.POSTGRES_DB_TEST)
  })

  test('takes every TEST_DB_* override', () => {
    const connection = buildTestConnection({
      TEST_DB_HOST: '127.0.0.1',
      TEST_DB_PORT: '55432',
      TEST_DB_USER: 'u',
      TEST_DB_PASSWORD: 'p',
      TEST_DB_NAME: 'n',
    })

    expect(connection).toMatchObject({ host: '127.0.0.1', port: 55432, user: 'u', password: 'p', database: 'n' })
  })

  test('accepts an empty TEST_DB_PASSWORD', () => {
    expect(buildTestConnection({ TEST_DB_PASSWORD: '' }).password).toBe('')
  })
})
