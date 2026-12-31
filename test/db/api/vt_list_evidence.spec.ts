import { afterEach, describe, expect, test } from '@jest/globals'
import { apiConfig } from '../../../src/api/config'
import { loadRoutes } from '../../../src/api/framework/registry'
import { createApiServer } from '../../../src/api/server'
import { markRunning } from '../../../src/core/apply/status'
import { seedWorld } from '../../helper/world_seed'
import type { State } from '../../spec/m8/_contract'
import { baseline, mkService, single, T, VPR, vtj } from '../../spec/m8/_world'
import { openTestDb } from '../core/harness'

// A list page with `trust_sections=evidence`: the records each entry's DID lists cost a fixed number of statements

const didOf = (id: number): string => `did:web:e${id}.test`

// Each filler is an entry that identifies an ecosystem of its own, with one schema and one record that names it
function world(fillers: number): State {
  const s = baseline()
  for (let i = 0; i < fillers; i++) {
    const entry = 100 + i
    const eco = String(100 + i)
    s.services.push(mkService(String(entry), '1', didOf(entry)))
    s.ecosystems.push({
      id: eco,
      vsId: String(entry),
      created: T(5),
      archived: false,
      activeVersion: 1,
      vsHistory: [{ vsId: String(entry), fromHeight: 5, untilHeight: null, transitionUntil: null }],
      issued: 0,
      verified: 0,
    })
    s.schemas.push({ ...structuredClone(s.schemas[3]), id: eco, ecosystemId: eco })
    s.vtjsc.push({
      ...structuredClone(vtj(s, '4')),
      url: `https://ecs.test/vtjsc/${eco}.json`,
      vprRef: `vpr:verana:${VPR}:cs:${eco}`,
      signerDid: didOf(entry),
      proof: { ok: true, verificationMethod: `${didOf(entry)}#k1`, key: `${didOf(entry)}#k1` },
    })
  }
  return s
}

let cleanup: (() => Promise<void>)[] = []
afterEach(async () => {
  for (const close of cleanup.reverse()) await close()
  cleanup = []
})

async function open(fillers: number) {
  const t = await openTestDb()
  cleanup.push(() => t.close())
  await markRunning(t.db)
  await seedWorld(t.db, single(world(fillers)))
  const api = createApiServer({
    db: t.db,
    routes: await loadRoutes(),
    config: apiConfig({}, { requestTimeoutMs: 60_000, cors: undefined }),
  })
  cleanup.push(() => api.close())
  const port = await api.listen(0, '127.0.0.1')
  const page = async () => {
    const res = await fetch(
      `http://127.0.0.1:${port}/v5/verifiable-service/list?sort=id&limit=1024&trust_data=summary&trust_sections=evidence`
    )
    expect(res.status).toBe(200)
    return (
      (await res.json()) as { verifiable_services: { id: string; trust_data: { evidence: { vtjscs: unknown[] } } }[] }
    ).verifiable_services
  }
  return { db: t.db, page }
}

describe('List Verifiable Services with trust_sections=evidence', () => {
  test('lists the records of each entry, and reads as many statements for 3 entries as for 60', async () => {
    const counts: number[] = []
    const reads: number[] = []
    for (const fillers of [3, 60]) {
      const { db, page } = await open(fillers)
      let statements = 0
      let listings = 0
      const count = (q: { sql: string }) => {
        if (!/indexer_state|"segments"|ecs_whitelist_version/.test(q.sql)) statements++
        if (/from "vtjsc_record_v" where vpr_schema_id = ANY/.test(q.sql)) listings++
      }
      db.on('query', count)
      const out = await page()
      db.removeListener('query', count)
      expect(out).toHaveLength(4 + fillers)
      const listed = out.filter((e) => e.trust_data.evidence.vtjscs.length > 0)
      expect(listed).toHaveLength(fillers + 1)
      counts.push(statements)
      reads.push(listings)
    }
    expect(reads[1]).toBe(reads[0])
    expect(reads[0]).toBeLessThanOrEqual(2)
    expect(counts[1]).toBe(counts[0])
  })
})
