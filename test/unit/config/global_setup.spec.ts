import { describe, expect, jest, test } from '@jest/globals'
import { composeProjectOf, externalDbKeys, planCompose } from '../../config/compose_plan'

const absent = async () => null

describe('planCompose', () => {
  test('starts no service when TEST_DB_HOST is set', async () => {
    const inspect = jest.fn(absent)

    const plan = await planCompose({ TEST_DB_HOST: '127.0.0.1' }, inspect)

    expect(plan.services).toEqual([])
    expect(inspect).not.toHaveBeenCalled()
  })

  test.each(['TEST_DB_PORT', 'TEST_DB_NAME', 'TEST_DB_USER'])('starts no service when %s is set', async (key) => {
    const inspect = jest.fn(absent)

    const plan = await planCompose({ [key]: 'x' }, inspect)

    expect(plan.services).toEqual([])
    expect(inspect).not.toHaveBeenCalled()
  })

  test('lists the external connection keys that are set', () => {
    expect(externalDbKeys({ TEST_DB_HOST: 'h', TEST_DB_NAME: 'n', TEST_DB_PASSWORD: 'p' })).toEqual([
      'TEST_DB_HOST',
      'TEST_DB_NAME',
    ])
    expect(externalDbKeys({})).toEqual([])
  })

  test('starts postgres and redis by default', async () => {
    expect((await planCompose({}, absent)).services).toEqual(['psql', 'redis'])
  })

  test('leaves redis alone when TEST_REDIS_URL is set', async () => {
    expect((await planCompose({ TEST_REDIS_URL: 'redis://127.0.0.1:56379' }, absent)).services).toEqual(['psql'])
  })

  test('accepts a fixed-name container of the same compose project', async () => {
    const project = composeProjectOf()

    expect((await planCompose({}, async () => project)).services).toEqual(['psql', 'redis'])
  })

  test('refuses a fixed-name container of another project', async () => {
    await expect(planCompose({}, async () => 'other')).rejects.toThrow(/psql_erascope.*"other"/)
  })

  test('refuses a fixed-name container outside any compose project', async () => {
    await expect(planCompose({}, async () => '')).rejects.toThrow(/no compose project/)
  })
})
