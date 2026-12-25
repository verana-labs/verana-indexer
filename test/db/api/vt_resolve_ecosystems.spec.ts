import { afterEach, describe, expect, test } from '@jest/globals'
import { apiConfig } from '../../../src/api/config'
import { loadRoutes } from '../../../src/api/framework/registry'
import { createApiServer } from '../../../src/api/server'
import { markRunning } from '../../../src/core/apply/status'
import type { Db } from '../../../src/core/types'
import { createResolver } from '../../../src/resolver/eval'
import { groupByEntry, lookup } from '../../../src/resolver/eval/matching'
import { isoOf } from '../../../src/resolver/eval/util'
import { openState } from '../../../src/resolver/state'
import { seedWorld } from '../../helper/world_seed'
import type { State } from '../../spec/m8/_contract'
import { baseline, DID, HEAD, mkService, single, T } from '../../spec/m8/_world'
import { openTestDb } from '../core/harness'

// Resolve with `ecosystems`: the section reads the ecosystems the DID can match, not every ecosystem of the registry

const didOf = (id: number): string => `did:web:e${id}.test`

// Ecosystem 1 is the baseline's, of entry 1. Ecosystem 2 moved from entry 1 to entry 5 with its window open, 3 is
// archived and of entry 1, 4 moved from entry 1 to entry 6 and its window is over, 5 is of entry 7. Each filler is of
// an entry of its own.
function world(fillers: number): State {
  const s = baseline()
  const eco = (id: number, vsId: number, over: Partial<State['ecosystems'][number]> = {}) => ({
    id: String(id),
    vsId: String(vsId),
    created: T(5),
    archived: false,
    activeVersion: 1,
    vsHistory: [{ vsId: String(vsId), fromHeight: 5, untilHeight: null, transitionUntil: null }],
    issued: 0,
    verified: 0,
    ...over,
  })
  for (const id of [5, 6, 7]) s.services.push(mkService(String(id), '1', didOf(id)))
  s.ecosystems.push(
    eco(2, 5, {
      vsHistory: [
        { vsId: '1', fromHeight: 5, untilHeight: 80, transitionUntil: T(200) },
        { vsId: '5', fromHeight: 80, untilHeight: null, transitionUntil: null },
      ],
    }),
    eco(3, 1, { archived: true, vsHistory: [{ vsId: '1', fromHeight: 5, untilHeight: null, transitionUntil: null }] }),
    eco(4, 6, {
      vsHistory: [
        { vsId: '1', fromHeight: 5, untilHeight: 80, transitionUntil: T(90) },
        { vsId: '6', fromHeight: 80, untilHeight: null, transitionUntil: null },
      ],
    }),
    eco(5, 7)
  )
  for (let i = 0; i < fillers; i++) {
    const entry = 100 + i
    s.services.push(mkService(String(entry), '1', didOf(entry)))
    s.ecosystems.push(eco(10 + i, entry))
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
  const url = `http://127.0.0.1:${port}/v5/verifiable-trust/resolve`
  const ask = async (did: string, includeArchived: boolean) => {
    const res = await fetch(url, { method: 'POST', body: JSON.stringify({ did, ecosystems: { includeArchived } }) })
    expect(res.status).toBe(200)
    return ((await res.json()) as { ecosystems: Record<string, unknown>[] }).ecosystems
  }
  return { db: t.db, ask }
}

// The section as it was: every ecosystem of the registry at the block, each asked how the DID matches it
async function reference(db: Db, did: string, includeArchived: boolean) {
  const { reader, context } = await openState(db, HEAD)
  const resolver = createResolver(reader, context)
  const rows = (await db('ecosystem_v')
    .whereNull('valid_to')
    .modify((q) => {
      if (!includeArchived) q.where('archived', false)
    })
    .orderBy('entry_id')
    .select('entry_id', 'vs_id')) as { entry_id: string; vs_id: string }[]
  const out: { id: string; match: string; transitionUntil: string | null }[] = []
  for (const row of rows) {
    const id = String(row.entry_id)
    const vsId = String(row.vs_id)
    const T0 = resolver.cx.time
    const found = await (async () => {
      const own = await resolver.cx.rows(did)
      const direct = groupByEntry(lookup(own, T0)).find((e) => e.vsId === vsId)
      if (direct) {
        return {
          match: direct.role,
          transitionUntil:
            direct.role === 'FORMER' && direct.transitionUntil !== null ? isoOf(direct.transitionUntil) : null,
        }
      }
      for (const move of (await resolver.cx.ecosystem(id))?.moves ?? []) {
        if (move.transitionUntil === null || T0 >= move.transitionUntil) continue
        const held = own.some(
          (r) =>
            r.vsId === move.formerVsId &&
            r.acquiredHeight <= move.untilHeight &&
            (r.replacedHeight === null || r.replacedHeight > move.untilHeight)
        )
        if (held) return { match: 'FORMER' as const, transitionUntil: isoOf(move.transitionUntil) }
      }
      return null
    })()
    if (found) out.push({ id, ...found })
  }
  return out
}

const shape = (list: Record<string, unknown>[]) =>
  list.map((e) => ({ id: e.id, match: e.match, transitionUntil: e.transitionUntil }))

describe('Resolve ecosystems', () => {
  test('serves what the section served when it asked every ecosystem of the registry', async () => {
    const { db, ask } = await open(6)
    const seen = new Set<string>()
    for (const did of [DID.ecs, didOf(5), didOf(6), didOf(7), DID.a, didOf(100)]) {
      for (const includeArchived of [false, true]) {
        const got = shape(await ask(did, includeArchived))
        expect(got).toEqual(await reference(db, did, includeArchived))
        for (const e of got) seen.add(`${e.id}:${e.match}:${includeArchived}`)
      }
    }
    expect([...seen].sort()).toEqual(
      expect.arrayContaining([
        '1:CURRENT:false',
        '2:FORMER:false',
        '3:CURRENT:true',
        '2:CURRENT:false',
        '5:CURRENT:false',
      ])
    )
    expect(seen.has('3:CURRENT:false')).toBe(false)
    expect(seen.has('4:FORMER:true')).toBe(false)
  })

  test('reads as many statements for one ecosystem of the registry as for two hundred', async () => {
    const counts: number[] = []
    for (const fillers of [1, 200]) {
      const { db, ask } = await open(fillers)
      await ask(DID.ecs, true)
      let statements = 0
      const count = (q: { sql: string }) => {
        if (!/indexer_state|"segments"|ecs_whitelist_version/.test(q.sql)) statements++
      }
      db.on('query', count)
      const out = await ask(DID.ecs, true)
      db.removeListener('query', count)
      expect(out.map((e) => e.id)).toEqual(['1', '2', '3'])
      counts.push(statements)
    }
    expect(counts[1]).toBe(counts[0])
  })
})
