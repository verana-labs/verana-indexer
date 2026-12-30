import { toBech32 } from '@cosmjs/encoding'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { policyAt } from '../../../../src/core/store/policy_map'
import type { SeedCtx } from '../../../../src/core/types'
import { CORPORATION, GOVERNANCE_FRAMEWORK_DOCUMENT } from '../../../../src/modules/co/entities'
import { seedCorporations } from '../../../../src/modules/co/seed'
import { openTestDb, type TestDb } from '../../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openTestDb({}, [])
})
afterEach(async () => {
  await t.close()
})

const addr = (n: number): string => toBech32('verana', new Uint8Array(32).fill(n))

const state = {
  co: {
    corporations: [
      {
        id: '1',
        policy_address: addr(1),
        created: '2026-12-15T19:30:23Z',
        language: 'en',
        active_version: 1,
        sponsor_corporation_id: '0',
        accepted_ngf_version: 1,
        acceptance_deadline: null,
        vs_id: '1',
      },
      {
        id: '2',
        policy_address: addr(2),
        created: '2026-12-15T19:30:40Z',
        language: 'fr-CA',
        active_version: 3,
        sponsor_corporation_id: '1',
        accepted_ngf_version: 2,
        acceptance_deadline: '2027-01-14T19:30:50Z',
        vs_id: '5',
      },
    ],
  },
  gf: {
    versions: [
      {
        id: '1',
        ecosystem_id: '0',
        corporation_id: '0',
        created: '0001-01-01T00:00:00Z',
        version: 1,
        active_since: null,
      },
      {
        id: '2',
        ecosystem_id: '0',
        corporation_id: '1',
        created: '0001-01-01T00:00:00Z',
        version: 1,
        active_since: null,
      },
      {
        id: '3',
        ecosystem_id: '0',
        corporation_id: '2',
        created: '2026-12-15T19:30:40Z',
        version: 1,
        active_since: '2026-12-15T19:30:41Z',
      },
      {
        id: '4',
        ecosystem_id: '7',
        corporation_id: '0',
        created: '2026-12-15T19:30:40Z',
        version: 1,
        active_since: null,
      },
    ],
    documents: [
      { id: '1', gfv_id: '1', created: '0001-01-01T00:00:00Z', language: 'en', url: 'n', digest_sri: 'n' },
      { id: '2', gfv_id: '2', created: '0001-01-01T00:00:00Z', language: 'en', url: 'u2', digest_sri: 'd2' },
      { id: '3', gfv_id: '4', created: '2026-12-15T19:30:40Z', language: 'en', url: 'e', digest_sri: 'e' },
    ],
  },
  group: {
    group_policies: [
      { address: addr(1), group_id: '2' },
      { address: addr(9), group_id: '9' },
    ],
  },
}

const GENESIS_NS = BigInt(Date.parse('2026-12-15T19:30:20Z')) * 1000000n + 500000000n
const GENESIS_SECONDS = BigInt(Date.parse('2026-12-15T19:30:20Z')) * 1000000n

const ctx = (): SeedCtx =>
  ({ trx: t.db, genesis: { initialHeight: 1, genesisTimeNs: GENESIS_NS }, seeded: () => [] }) as unknown as SeedCtx

describe('genesis corporations (C13)', () => {
  test('the corporations as exported: "0" sponsor is null, times in nanoseconds', async () => {
    const records = await seedCorporations(state, ctx())
    const corporations = records.filter((r) => r.entityType === 'CORPORATION')
    expect(corporations.map((r) => r.key)).toEqual(['1', '2'])
    expect(corporations[0].fields).toEqual({
      id: '1',
      policy_address: addr(1),
      created: BigInt(Date.parse('2026-12-15T19:30:23Z')) * 1000000n,
      language: 'en',
      vs_id: '1',
      active_version: 1,
      sponsor_corporation_id: null,
      accepted_ngf_version: 1,
      acceptance_deadline: null,
      creation_fee: null,
    })
    expect(corporations[1].fields).toMatchObject({
      sponsor_corporation_id: '1',
      active_version: 3,
      accepted_ngf_version: 2,
      acceptance_deadline: BigInt(Date.parse('2027-01-14T19:30:50Z')) * 1000000n,
    })
  })

  test('the policy address is stored in lower case', async () => {
    const upper = {
      ...state,
      co: {
        ...state.co,
        corporations: state.co.corporations.map((c, i) =>
          i === 0 ? { ...c, policy_address: addr(1).toUpperCase() } : c
        ),
      },
    }
    const records = await seedCorporations(upper, ctx())
    expect(records.find((r) => r.entityType === 'CORPORATION')?.fields.policy_address).toBe(addr(1))
  })

  test('A3 versions and documents of corporations only; version 1 without times gets the genesis time in whole seconds', async () => {
    const records = await seedCorporations(state, ctx())
    const versions = records.filter((r) => r.entityType === 'GOVERNANCE_FRAMEWORK_VERSION')
    expect(versions.map((r) => r.key)).toEqual(['2', '3'])
    expect(versions[0].fields).toMatchObject({
      corporation_id: '1',
      ecosystem_id: null,
      created: GENESIS_SECONDS,
      active_since: GENESIS_SECONDS,
    })
    expect(versions[1].fields).toMatchObject({
      corporation_id: '2',
      created: BigInt(Date.parse('2026-12-15T19:30:40Z')) * 1000000n,
      active_since: BigInt(Date.parse('2026-12-15T19:30:41Z')) * 1000000n,
    })
    const documents = records.filter((r) => r.entityType === 'GOVERNANCE_FRAMEWORK_DOCUMENT')
    expect(documents.map((r) => [r.key, r.fields.gfv_id, r.fields.url])).toEqual([['2', '2', 'u2']])
    expect(documents[0].fields.created).toBe(GENESIS_SECONDS)
    for (const r of versions) expect(r.fields.acceptance_deadline).toBeNull()
    for (const r of documents) expect(r.fields.creation_fee).toBeNull()
  })

  test('C6 the policy of a corporation is mapped to its genesis group, anchored at the initial height', async () => {
    await seedCorporations(state, ctx())
    expect(await policyAt(t.db, addr(1), 1)).toMatchObject({ groupId: 2, corporationId: 1, council: false })
    expect(await policyAt(t.db, addr(2), 1)).toBeNull()
    expect(await policyAt(t.db, addr(9), 1)).toBeNull()
  })

  test('vs_id "0" is a corporation without an identifier', async () => {
    const none = { ...state, co: { corporations: [{ ...state.co.corporations[0], vs_id: '0' }] } }
    const records = await seedCorporations(none, ctx())
    expect(records.find((r) => r.entityType === 'CORPORATION')?.fields.vs_id).toBeNull()
  })

  test('at a restart the fees the indexer holds are left out of the records, a new entry has none', async () => {
    await t.store.write(t.db as never, CORPORATION, 1, 5, {
      id: 1,
      policy_address: addr(1),
      created: GENESIS_SECONDS,
      language: 'en',
      vs_id: 1,
      active_version: 1,
      sponsor_corporation_id: null,
      accepted_ngf_version: 1,
      acceptance_deadline: null,
      modified: GENESIS_SECONDS,
      creation_fee: { denom: 'uvna', amount: '7' },
    })
    await t.store.write(t.db as never, GOVERNANCE_FRAMEWORK_DOCUMENT, 2, 5, {
      id: 2,
      gfv_id: 2,
      created: GENESIS_SECONDS,
      language: 'en',
      url: 'u2',
      digest_sri: 'd2',
      modified: GENESIS_SECONDS,
      creation_fee: { denom: 'uvna', amount: '8' },
    })
    const restart = {
      trx: t.db,
      store: t.store,
      genesis: { initialHeight: 500, genesisTimeNs: GENESIS_NS },
      seeded: () => [],
    } as unknown as SeedCtx
    const records = await seedCorporations(state, restart)
    const of = (type: string, key: string) => records.find((r) => r.entityType === type && r.key === key)?.fields
    expect(of('CORPORATION', '1')).not.toHaveProperty('creation_fee')
    expect(of('CORPORATION', '2')?.creation_fee).toBeNull()
    expect(of('GOVERNANCE_FRAMEWORK_DOCUMENT', '2')).not.toHaveProperty('creation_fee')
    expect(of('GOVERNANCE_FRAMEWORK_VERSION', '2')?.acceptance_deadline).toBeNull()
  })

  test('a genesis without co or gf seeds nothing', async () => {
    expect(await seedCorporations({}, ctx())).toEqual([])
  })

  test('a version after the first keeps the times it carries, none is substituted', async () => {
    const draft = {
      id: '9',
      ecosystem_id: '0',
      corporation_id: '1',
      created: '2026-12-15T19:30:20.5Z',
      version: 2,
      active_since: null,
    }
    const records = await seedCorporations({ ...state, gf: { ...state.gf, versions: [draft], documents: [] } }, ctx())
    expect(records.find((r) => r.entityType === 'GOVERNANCE_FRAMEWORK_VERSION')?.fields).toMatchObject({
      created: BigInt(Date.parse('2026-12-15T19:30:20.5Z')) * 1000000n,
      active_since: null,
    })
  })

  test('a corporation without a created time is refused', async () => {
    const bad = { ...state, co: { corporations: [{ ...state.co.corporations[0], created: '0001-01-01T00:00:00Z' }] } }
    await expect(seedCorporations(bad, ctx())).rejects.toThrow(/created/)
  })
})
