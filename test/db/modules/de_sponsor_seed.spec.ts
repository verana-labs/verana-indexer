import { toBech32 } from '@cosmjs/encoding'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { ensureBlockPartitions } from '../../../src/core/store/partitions'
import type { SeedCtx, SeedRecord } from '../../../src/core/types'
import { SPONSORSHIP } from '../../../src/modules/de/entities'
import { seedSponsorships } from '../../../src/modules/de/sponsor'
import { noLog, openTestDb, type TestDb } from '../core/harness'

let t: TestDb

const SEC = 1_000_000_000n
const addr = (n: number): string => toBech32('verana', new Uint8Array(32).fill(n))
const uvna = (n: number) => [{ denom: 'uvna', amount: String(n) }]
const URLS = ['/verana.vs.v1.MsgRegisterVerifiableService', '/verana.ec.v1.MsgCreateEcosystem']

beforeEach(async () => {
  t = await openTestDb()
  await t.db.transaction((trx) => ensureBlockPartitions(trx, 1, 1000))
})
afterEach(async () => {
  await t.close()
})

const corporations = [1, 2, 3].map((id) => ({
  entityType: 'CORPORATION',
  key: String(id),
  fields: { policy_address: addr(id) },
}))

const entry = (over: Record<string, unknown> = {}) => ({
  sponsor_corporation_id: '1',
  sponsored_corporation_id: '2',
  msg_types: ['MSG_TYPE_CREATE_ECOSYSTEM'],
  spend_limit: uvna(5),
  remaining_spend: uvna(4),
  expiration: null,
  period: null,
  covers_fees: false,
  fee_spend_limit: [],
  created: '2026-12-16T10:44:24.051475138Z',
  ...over,
})

const state = (sponsorships: unknown[], allowances: unknown[] = []) => ({
  de: { sponsorships },
  feegrant: { allowances },
  td: { params: { max_gas_per_msg_type: URLS.map((u) => ({ msg_type_url: u, max_gas: '1' })) } },
})

async function seed(appState: unknown, initialHeight = 1): Promise<SeedRecord[]> {
  let out: SeedRecord[] = []
  await t.db.transaction(async (trx) => {
    const ctx: SeedCtx = {
      trx,
      genesis: {
        chainId: 'test-1',
        initialHeight,
        genesisTimeNs: 1_800_000_000n * SEC,
        kind: 'FIRST',
        vprId: '1',
      } as SeedCtx['genesis'],
      store: t.store,
      items: t.items,
      metrics: t.metrics,
      log: noLog,
      seeded: (type) => (type === 'CORPORATION' ? (corporations as SeedRecord[]) : []),
    }
    out = await seedSponsorships(appState, ctx)
  })
  return out
}

describe('S15 genesis de sponsorships', () => {
  test('a record per entry with the terms and created, remaining_spend not stored, no raise marks', async () => {
    const out = await seed(state([entry()]))
    expect(out).toHaveLength(1)
    expect(out[0]).toMatchObject({ entityType: 'SPONSORSHIP', key: '1/2' })
    expect(out[0].fields).toEqual({
      sponsor_corporation_id: '1',
      sponsored_corporation_id: '2',
      msg_types: ['MSG_TYPE_CREATE_ECOSYSTEM'],
      spend_limit: uvna(5),
      expiration: null,
      period: null,
      covers_fees: false,
      fee_spend_limit: [],
      created: 1797417864n * SEC + 51475138n,
    })
  })

  test('the zero time of an unset expiration is null, a set one keeps its sub-second part', async () => {
    const out = await seed(
      state([
        entry({ expiration: '0001-01-01T00:00:00Z' }),
        entry({ sponsored_corporation_id: '3', expiration: '2026-12-16T10:46:24.950424555Z' }),
      ])
    )
    expect(out[0].fields.expiration).toBeNull()
    expect(out[1].fields.expiration).toBe(1797417984n * SEC + 950424555n)
  })

  test('S4 a sponsorship that covers fees seeds its SPONSORSHIP fee grant, with the urls of the allowance of the slot', async () => {
    const urls = ['/verana.ac.v1.MsgStartOnboarding']
    const out = await seed(
      state(
        [entry({ covers_fees: true, fee_spend_limit: uvna(2), period: '60s', expiration: '2026-12-16T10:46:24Z' })],
        [
          {
            granter: addr(1),
            grantee: addr(2),
            allowance: { '@type': '/cosmos.feegrant.v1beta1.AllowedMsgAllowance', allowed_messages: urls },
          },
        ]
      ),
      932
    )
    expect(out.map((r) => r.entityType)).toEqual(['SPONSORSHIP', 'FEE_GRANT'])
    expect(out[1].key).toBe(`1/${addr(2)}`)
    expect(out[1].fields).toEqual({
      kind: 'SPONSORSHIP',
      grantor_corporation_id: '1',
      grantee: addr(2),
      msg_types: [],
      allowed_msg_type_urls: urls,
      spend_limit: uvna(2),
      expiration: 1797417984n * SEC,
      period: 60n,
      granted_at: 1_800_000_000n * SEC,
      granted_height: 932,
    })
  })

  test('without an allowance in the export the urls are those of the td parameter', async () => {
    const out = await seed(state([entry({ covers_fees: true })]))
    expect(out[1].fields.allowed_msg_type_urls).toEqual(URLS)
  })

  test('an entry that names a corporation the genesis lacks halts, naming the entry', async () => {
    await expect(seed(state([entry({ covers_fees: true, sponsored_corporation_id: '9' })]))).rejects.toThrow(
      'genesis sponsorship 1/9: corporation 9 is not in the genesis'
    )
    await expect(seed(state([entry({ sponsor_corporation_id: '8' })]))).rejects.toThrow(
      'genesis sponsorship 8/2: corporation 8 is not in the genesis'
    )
  })

  test('an entry with no created time is an error', async () => {
    await expect(seed(state([entry({ created: '0001-01-01T00:00:00Z' })]))).rejects.toThrow('has no created time')
  })

  test('a restart keeps the expiration of a live row with the same period: the export holds the cycle the node reached', async () => {
    const fields = {
      sponsor_corporation_id: '1',
      sponsored_corporation_id: '2',
      msg_types: [],
      spend_limit: uvna(5),
      expiration: 100n * SEC,
      period: 60n,
      covers_fees: false,
      fee_spend_limit: [],
      created: 50n * SEC,
    }
    await t.db.transaction(async (trx) => {
      const id = await t.store.newEntry(trx, SPONSORSHIP, '1/2')
      await t.store.write(trx, SPONSORSHIP, id, 5, {
        ...fields,
        last_raised_at: null,
        last_raised_height: null,
        deleted: false,
      })
    })
    const kept = await seed(state([entry({ period: '60s', expiration: '2026-12-16T10:46:24Z' })]), 10)
    expect(kept[0].fields.expiration).toBe(100n * SEC)
    // another period is a change of the sponsorship: the export value stands
    const changed = await seed(state([entry({ period: '120s', expiration: '2026-12-16T10:46:24Z' })]), 10)
    expect(changed[0].fields.expiration).toBe(1797417984n * SEC)
  })
})
