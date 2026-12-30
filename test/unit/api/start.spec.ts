import { afterEach, expect, jest, test } from '@jest/globals'
import type { Knex } from 'knex'
import { startApi } from '../../../src/api/start'

afterEach(() => {
  jest.restoreAllMocks()
})

test('a layout that finds no route fails the start', async () => {
  jest.spyOn(process, 'cwd').mockReturnValue('/nonexistent')
  await expect(startApi({ db: {} as Knex, port: 0 })).rejects.toThrow(/no routes in \/nonexistent\/src: .*NODE_ENV/)
})
