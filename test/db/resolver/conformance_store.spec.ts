import { afterAll, beforeAll, beforeEach, describe, expect, jest, test } from '@jest/globals'
import { SqlStateReader } from '../../../src/resolver/state'
import { applyMigrations, openEmptyDb } from '../core/harness'

const D2020 = 'https://json-schema.org/draft/2020-12/schema'
const NEEDS_A = JSON.stringify({ $schema: D2020, required: ['a'] })
const NEEDS_B = JSON.stringify({ $schema: D2020, required: ['b'] })
const WITH_A = { identity: 'with-a', document: { a: 1 } }
const WITH_B = { identity: 'with-b', document: { b: 1 } }

describe('the kept results of check 3', () => {
  let t: Awaited<ReturnType<typeof openEmptyDb>>
  beforeAll(async () => {
    t = await openEmptyDb()
    await applyMigrations(t.db)
  })
  afterAll(async () => {
    await t.close()
  })
  beforeEach(async () => {
    await t.db('resolver_conformance').delete()
  })

  const reader = () => new SqlStateReader(t.db, { height: 1, timeNs: 1n, head: true })

  // the store with a check that is counted
  async function withStore(
    run: (store: typeof import('../../../src/resolver/conformance_store'), check: jest.Mock) => Promise<void>
  ) {
    const real = jest.requireActual<typeof import('../../../src/resolver/eval/conformance_thread')>(
      '../../../src/resolver/eval/conformance_thread'
    )
    const check = jest.fn(real.conformsApart)
    await jest.isolateModulesAsync(async () => {
      jest.doMock('../../../src/resolver/eval/conformance_thread', () => ({ conformsApart: check }))
      await run(await import('../../../src/resolver/conformance_store'), check as unknown as jest.Mock)
    })
    jest.dontMock('../../../src/resolver/eval/conformance_thread')
  }

  test('one per credential and json_schema, made once', async () => {
    await withStore(async ({ keepConformance }, check) => {
      for (const _ of [1, 2])
        for (const jsonSchema of [NEEDS_A, NEEDS_B])
          for (const credential of [WITH_A, WITH_B]) await keepConformance(t.db, jsonSchema, credential)
      expect(check).toHaveBeenCalledTimes(4)
    })
    const r = reader()
    expect(
      await Promise.all([
        r.conformance('with-a', NEEDS_A),
        r.conformance('with-a', NEEDS_B),
        r.conformance('with-b', NEEDS_A),
        r.conformance('with-b', NEEDS_B),
        r.conformance('with-c', NEEDS_A),
        r.conformance('with-a', `${NEEDS_A} `),
      ])
    ).toEqual([true, false, false, true, null, null])
  })

  test('the reads of one turn go to one statement', async () => {
    const r = reader()
    const queries: string[] = []
    const onQuery = (q: { sql: string }) => queries.push(q.sql)
    t.db.on('query', onQuery)
    await Promise.all(Array.from({ length: 50 }, (_, i) => r.conformance(`c${i}`, i % 2 ? NEEDS_A : NEEDS_B)))
    t.db.removeListener('query', onQuery)
    expect(queries).toHaveLength(1)
  })

  test('none of a credential that is no JSON object, nor of a check that comes to no result', async () => {
    await withStore(async ({ keepConformance }, check) => {
      await keepConformance(t.db, NEEDS_A, { identity: 'text', document: null })
      expect(check).not.toHaveBeenCalled()
      check.mockImplementationOnce(async () => ({ ok: false, undecided: true }))
      await keepConformance(t.db, NEEDS_A, WITH_A)
      expect(await t.db('resolver_conformance')).toEqual([])
      await keepConformance(t.db, NEEDS_A, WITH_A)
      expect(await t.db('resolver_conformance')).toMatchObject([{ identity_sha256: 'with-a', ok: true }])
    })
  })
})
