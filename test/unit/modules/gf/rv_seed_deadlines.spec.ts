import { describe, expect, test } from '@jest/globals'
import type { SeedCtx, SeedRecord } from '../../../../src/core/types'
import { GOVERNANCE_FRAMEWORK_VERSION_TYPE } from '../../../../src/modules/gf/entities'
import { seedDeadlines } from '../../../../src/modules/gf/seed'

// A transaction whose reads return no row
const trx = (() => {
  const query: Record<string, unknown> = {}
  const chain = () => query
  for (const name of ['whereNull', 'where']) query[name] = chain
  query.select = () => Promise.resolve([])
  return () => query
})() as unknown as SeedCtx['trx']

describe('gf seedDeadlines at the size of a network', () => {
  test('the deadline pass is linear in the number of versions and subjects', async () => {
    const n = 20000
    const versions: SeedRecord[] = Array.from({ length: n }, (_, i) => ({
      entityType: GOVERNANCE_FRAMEWORK_VERSION_TYPE,
      key: String(i + 1),
      fields: { id: String(i + 1), ecosystem_id: null, corporation_id: String(i + 1), version: 1 },
    }))
    const appState = {
      co: {
        corporations: Array.from({ length: n }, (_, i) => ({
          id: String(i + 1),
          active_version: 1,
          acceptance_deadline: null,
        })),
      },
      ec: { ecosystems: [] },
      gf: {
        network_governance: { network_governance_framework_versions: [], ngf_acceptance_deadline: null },
        ecosystem_acceptances: [],
        versions: [],
        documents: [],
      },
    }
    const ctx = {
      trx,
      genesis: { initialHeight: 1 },
      seeded: () => versions,
      store: { get: async () => null },
      log: { warn: () => undefined },
    } as unknown as SeedCtx
    const start = Date.now()
    await seedDeadlines(appState, ctx)
    expect(Date.now() - start).toBeLessThan(1500)
  })
})
