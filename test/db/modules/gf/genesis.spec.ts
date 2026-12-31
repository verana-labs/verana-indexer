import { readFileSync } from 'node:fs'
import path from 'node:path'
import { gunzipSync } from 'node:zlib'
import { afterAll, afterEach, beforeAll, describe, expect, test } from '@jest/globals'
import { parseTimeNs } from '../../../../src/core/decode/time'
import { compareAll, seedAll } from '../../../../src/core/genesis/seed'
import { loadRegistry, type Registry } from '../../../../src/core/registry'
import type { GenesisInfo, Trx } from '../../../../src/core/types'
import { replayRecordings } from '../../../../src/scripts/replay'
import { M3B_DIR } from '../../../helper/recordings'
import { readHeader } from '../../../replay/recording'
import { blockCtx, openTestDb, type TestDb } from '../../core/harness'

type Row = Record<string, string | number | null | undefined>
interface State {
  co: { corporations: Row[] }
  ec: { ecosystems: Row[] }
  gf: {
    versions: Row[]
    documents: Row[]
    ecosystem_acceptances: Row[]
    network_governance: { network_governance_framework_versions: string[]; ngf_acceptance_deadline: string | null }
    gfv_counter: string
    gfd_counter: string
  }
}

const M3B_TYPES = [
  'GOVERNANCE_FRAMEWORK_VERSION',
  'GOVERNANCE_FRAMEWORK_DOCUMENT',
  'ECOSYSTEM_ACCEPTANCE',
  'NETWORK_GOVERNANCE',
]

let t: TestDb
let registry: Registry
let genesis: GenesisInfo
let original: State

// The state the first segment of the m3b recording ends in, and the export the second segment starts from
beforeAll(async () => {
  registry = await loadRegistry()
  t = await openTestDb({}, [...registry.entities.values()].flat())
  const results = await replayRecordings({
    db: t.db,
    registry,
    files: [path.join(M3B_DIR, 'seg1.jsonl.gz')],
    commitBlocks: 500,
  })
  if (results.some((r) => r.status !== 'done')) throw new Error(`replay stopped: ${JSON.stringify(results)}`)
  const header = await readHeader(path.join(M3B_DIR, 'seg2.jsonl.gz'))
  const g = header.genesis as { genesis_time: string; chain_id: string; app_state: State }
  original = g.app_state
  genesis = {
    chainId: g.chain_id,
    initialHeight: header.initial_height,
    genesisTimeNs: parseTimeNs(g.genesis_time),
    kind: 'EXPORTED',
    vprId: 'vpr',
  }
}, 600000)
afterAll(async () => {
  await t.close()
})
afterEach(() => {
  t.store.reset()
  t.items.reset()
})

const clone = (): State => JSON.parse(JSON.stringify(original)) as State

class Rollback extends Error {}

// Runs a restart compare on `appState` and lets `check` look at the result; the database is left as it was
async function restart(appState: State, check: (trx: Trx) => Promise<void>, at: GenesisInfo = genesis): Promise<void> {
  try {
    await t.db.transaction(async (trx) => {
      const env = { registry, ctx: blockCtx(t, trx, at.initialHeight, at.genesisTimeNs), genesis: at, appState }
      await compareAll(env)
      await t.items.flush(trx)
      await check(trx)
      throw new Rollback()
    })
  } catch (e) {
    if (!(e instanceof Rollback)) throw e
  }
}

const genesisItems = (trx: Trx, ...types: string[]) =>
  trx('activity_items')
    .where({ origin: 'GENESIS', height: String(genesis.initialHeight) })
    .whereIn('entity_type', types)
    .orderBy('id')

const inForce = (trx: Trx, table: string, id: string) =>
  trx(table)
    .where('entry_id', id)
    .where('valid_from', '<=', String(genesis.initialHeight))
    .andWhere((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(genesis.initialHeight)))
    .first()

const ns = (text: string): string => String(parseTimeNs(text))

describe('restart compare of the governance frameworks', () => {
  test('G14 N8 AC5 an export equal to the indexed state gives no item for a version, document, acceptance or network framework', async () => {
    await restart(clone(), async (trx) => {
      expect((await genesisItems(trx, ...M3B_TYPES)).map((i) => `${i.entity_type} ${i.entity_key}`)).toEqual([])
    })
  })

  test('A2 G5 an exported subject deadline gives the version in force a version item and keeps the other versions', async () => {
    const state = clone()
    const eco = state.ec.ecosystems.find((e) => e.id === '7') as Row
    const before = ns(eco.acceptance_deadline as string)
    eco.acceptance_deadline = '2030-01-01T00:00:00Z'
    const version = state.gf.versions.find((v) => v.ecosystem_id === '7' && v.version === eco.active_version) as Row
    await restart(state, async (trx) => {
      const items = await genesisItems(trx, 'GOVERNANCE_FRAMEWORK_VERSION')
      expect(items.map((i) => i.entity_key)).toEqual([String(version.id)])
      expect(items[0].changes).toMatchObject({ acceptance_deadline: '2030-01-01T00:00:00Z' })
      expect((await genesisItems(trx, 'ECOSYSTEM')).map((i) => i.entity_key)).toEqual(['7'])
      expect((await inForce(trx, 'governance_framework_version_v', String(version.id))).acceptance_deadline).toBe(
        ns('2030-01-01T00:00:00Z')
      )
      const earlier = state.gf.versions.find((v) => v.ecosystem_id === '7' && v.version === 4) as Row
      expect((await inForce(trx, 'governance_framework_version_v', String(earlier.id))).acceptance_deadline).not.toBe(
        ns('2030-01-01T00:00:00Z')
      )
    })
    expect(before).not.toBe(ns('2030-01-01T00:00:00Z'))
  })

  test('G14 a document that differs, a new draft with its document and a new network deadline each give a GENESIS item', async () => {
    const state = clone()
    const doc = state.gf.documents.find((d) => d.gfv_id === '26') as Row
    doc.url = 'https://example.com/changed'
    const gfv = String(Number(state.gf.gfv_counter) + 1)
    const gfd = String(Number(state.gf.gfd_counter) + 1)
    state.gf.versions.push({
      id: gfv,
      ecosystem_id: '7',
      corporation_id: '0',
      created: '2026-12-16T03:55:00Z',
      version: 6,
      active_since: null,
    })
    state.gf.documents.push({
      id: gfd,
      gfv_id: gfv,
      created: '2026-12-16T03:55:00Z',
      language: 'en',
      url: 'https://example.com/draft',
      digest_sri: 'sha384-abc',
    })
    state.gf.network_governance.ngf_acceptance_deadline = '2031-01-01T00:00:00Z'
    await restart(state, async (trx) => {
      const rows = await genesisItems(trx, ...M3B_TYPES)
      expect(rows.map((r) => `${r.entity_type} ${r.entity_key}`).sort()).toEqual(
        [
          `GOVERNANCE_FRAMEWORK_DOCUMENT ${gfd}`,
          `GOVERNANCE_FRAMEWORK_DOCUMENT ${doc.id}`,
          `GOVERNANCE_FRAMEWORK_VERSION ${gfv}`,
          // the network version in force takes the new network deadline (L2334)
          'GOVERNANCE_FRAMEWORK_VERSION 14',
          'NETWORK_GOVERNANCE network',
        ].sort((a, b) => a.localeCompare(b))
      )
      const changed = rows.find((r) => r.entity_key === String(doc.id))
      expect(changed?.changes).toMatchObject({ url: 'https://example.com/changed' })
      const draft = rows.find((r) => r.entity_key === gfv)
      expect(draft?.changes).toMatchObject({ ecosystem_id: '7', corporation_id: null, version: 6, active_since: null })
      expect(draft?.changes).toMatchObject({ acceptance_deadline: null })
      expect(draft?.vs_ids).toHaveLength(1)
      const network = rows.find((r) => r.entity_type === 'NETWORK_GOVERNANCE')
      expect(network?.network).toBe(true)
      expect(network?.changes.ngf_acceptance_deadline).toBe('2031-01-01T00:00:00Z')
    })
  })

  test('AC5 A4 a new acceptance gets a new entry and a changed one keeps its entry, each with a GENESIS item', async () => {
    const state = clone()
    const kept = state.gf.ecosystem_acceptances.find((a) => a.ecosystem_id === '7' && a.corporation_id === '10') as Row
    kept.version = 4
    state.gf.ecosystem_acceptances.push({
      ecosystem_id: '7',
      corporation_id: '14',
      version: 5,
      accepted: '2026-12-16T03:59:00Z',
    })
    await restart(state, async (trx) => {
      const rows = await genesisItems(trx, 'ECOSYSTEM_ACCEPTANCE')
      expect(rows.map((r) => r.entity_key).sort()).toEqual(['7/10', '7/14'])
      expect(rows.find((r) => r.entity_key === '7/14')?.changes).toEqual({
        ecosystem_id: '7',
        corporation_id: '14',
        version: 5,
        accepted: '2026-12-16T03:59:00Z',
      })
      const keys = await trx('ecosystem_acceptance_keys').whereIn('key', ['7/10', '7/14'])
      expect(keys).toHaveLength(2)
      const rowsOf = await trx('ecosystem_acceptance_v').where('entry_id', keys.find((k) => k.key === '7/10')?.entry_id)
      expect(rowsOf.filter((r) => r.valid_to === null)).toHaveLength(1)
      expect(rowsOf.length).toBeGreaterThan(1)
    })
  })

  test('A12 a version, a document or an acceptance the index holds and the export lacks stops the restart', async () => {
    const noVersion = clone()
    noVersion.gf.versions = noVersion.gf.versions.filter((v) => v.id !== '26')
    await expect(restart(noVersion, async () => undefined)).rejects.toThrow(
      'history incomplete: governance framework version 26'
    )
    const noDocument = clone()
    noDocument.gf.documents = noDocument.gf.documents.filter((d) => d.id !== '33')
    await expect(restart(noDocument, async () => undefined)).rejects.toThrow('governance framework document 33')
    const noAcceptance = clone()
    noAcceptance.gf.ecosystem_acceptances = noAcceptance.gf.ecosystem_acceptances.slice(1)
    await expect(restart(noAcceptance, async () => undefined)).rejects.toThrow('ecosystem acceptance 7/10')
  })

  test('A2 an exported active_version with no version row is tolerated: the ecosystem item, no invented version', async () => {
    const state = clone()
    const eco = state.ec.ecosystems.find((e) => e.id === '1') as Row
    eco.active_version = 9
    eco.acceptance_deadline = '2030-01-01T00:00:00Z'
    await restart(state, async (trx) => {
      expect((await genesisItems(trx, 'ECOSYSTEM')).map((i) => i.entity_key)).toEqual(['1'])
      expect(await genesisItems(trx, 'GOVERNANCE_FRAMEWORK_VERSION')).toEqual([])
    })
  })
})

describe('first genesis', () => {
  test('G12 A3 the network versions, acceptances and the network framework are seeded with one GENESIS item each', async () => {
    const header = await readHeader(path.join(M3B_DIR, 'seg1.jsonl.gz'))
    const g = header.genesis as { genesis_time: string; chain_id: string; app_state: State }
    const fresh = await openTestDb({}, [...registry.entities.values()].flat())
    try {
      const first: GenesisInfo = {
        chainId: g.chain_id,
        initialHeight: header.initial_height,
        genesisTimeNs: parseTimeNs(g.genesis_time),
        kind: 'FIRST',
        vprId: 'vpr',
      }
      await fresh.db.transaction(async (trx) => {
        const env = {
          registry,
          ctx: blockCtx(fresh, trx, first.initialHeight, first.genesisTimeNs),
          genesis: first,
          appState: g.app_state,
        }
        await seedAll(env)
        await fresh.items.flush(trx)
      })
      const network = await fresh.db('activity_items').where({ entity_type: 'NETWORK_GOVERNANCE', origin: 'GENESIS' })
      expect(network).toHaveLength(1)
      expect(network[0].changes).toEqual({
        network_governance_framework_versions: g.app_state.gf.network_governance.network_governance_framework_versions,
        ngf_acceptance_deadline: null,
      })
      const version = await fresh.db('governance_framework_version_v').where('entry_id', '1').first()
      const truncated = String(first.genesisTimeNs - (first.genesisTimeNs % BigInt(1000000000)))
      expect(version).toMatchObject({
        created: truncated,
        active_since: truncated,
        ecosystem_id: null,
        corporation_id: null,
      })
      expect(
        (await fresh.db('activity_items').where({ entity_type: 'GOVERNANCE_FRAMEWORK_VERSION', entity_key: '1' }))[0]
          .network
      ).toBe(true)
    } finally {
      await fresh.close()
    }
  }, 120000)
})

describe('deadlines of a genesis that seeds rows', () => {
  test('G5 the version in force of each subject takes the exported subject deadline, the others none', async () => {
    const fresh = await openTestDb({}, [...registry.entities.values()].flat())
    try {
      await fresh.db.transaction(async (trx) => {
        const env = {
          registry,
          ctx: blockCtx(fresh, trx, genesis.initialHeight, genesis.genesisTimeNs),
          genesis: { ...genesis, kind: 'FIRST' as const },
          appState: original,
        }
        await seedAll(env)
        await fresh.items.flush(trx)
      })
      const deadline = async (id: string) =>
        (await fresh.db('governance_framework_version_v').where('entry_id', id).first()).acceptance_deadline
      const eco = original.ec.ecosystems.find((e) => e.id === '7') as Row
      const active = original.gf.versions.find((v) => v.ecosystem_id === '7' && v.version === eco.active_version) as Row
      const earlier = original.gf.versions.find((v) => v.ecosystem_id === '7' && v.version === 4) as Row
      expect(await deadline(String(active.id))).toBe(ns(eco.acceptance_deadline as string))
      expect(await deadline(String(earlier.id))).toBeNull()
      const listed = original.gf.network_governance.network_governance_framework_versions
      const network = await fresh.db('governance_framework_version_v').whereIn('entry_id', listed).orderBy('version')
      const inForce = network.filter((r) => r.active_since !== null).at(-1)
      expect(inForce.acceptance_deadline).toBe(ns(original.gf.network_governance.ngf_acceptance_deadline as string))
    } finally {
      await fresh.close()
    }
  }, 120000)
})

// The node-valid genesis files of the m3b recording (exports of its end state, edited in the gf part), as restarts
const fixture = (name: string): { state: State; at: GenesisInfo } => {
  const g = JSON.parse(
    gunzipSync(readFileSync(path.join(M3B_DIR, 'synthetic', `${name}.json.gz`))).toString('utf8')
  ) as { genesis_time: string; chain_id: string; app_state: State }
  return {
    state: g.app_state,
    at: { ...genesis, chainId: g.chain_id, genesisTimeNs: parseTimeNs(g.genesis_time) },
  }
}

describe('the synthetic genesis fixtures of the m3b recording', () => {
  test('restart-missing-version and restart-missing-acceptance stop the restart (A12)', async () => {
    const noVersion = fixture('genesis-gf-restart-missing-version')
    await expect(restart(noVersion.state, async () => undefined, noVersion.at)).rejects.toThrow(/version \d+/)
    const noAcceptance = fixture('genesis-gf-restart-missing-acceptance')
    await expect(restart(noAcceptance.state, async () => undefined, noAcceptance.at)).rejects.toThrow(/acceptance/)
  })

  test('subject-deadline-changed gives the ecosystem item and the item of its version in force (A2)', async () => {
    const f = fixture('genesis-gf-subject-deadline-changed')
    await restart(
      f.state,
      async (trx) => {
        expect(
          (await genesisItems(trx, ...M3B_TYPES, 'ECOSYSTEM')).map((i) => `${i.entity_type} ${i.entity_key}`)
        ).toEqual(['ECOSYSTEM 5', 'GOVERNANCE_FRAMEWORK_VERSION 22'])
      },
      f.at
    )
  })

  test('restart-changes gives an item for each changed, new or moved row', async () => {
    const f = fixture('genesis-gf-restart-changes')
    await restart(
      f.state,
      async (trx) => {
        const rows = await genesisItems(trx, ...M3B_TYPES)
        expect(rows.map((r) => `${r.entity_type} ${r.entity_key}`).sort()).toEqual([
          'ECOSYSTEM_ACCEPTANCE 7/1',
          'ECOSYSTEM_ACCEPTANCE 7/10',
          'GOVERNANCE_FRAMEWORK_DOCUMENT 69',
          'GOVERNANCE_FRAMEWORK_DOCUMENT 70',
          // the network version in force takes the new network deadline (L2334)
          'GOVERNANCE_FRAMEWORK_VERSION 14',
          'GOVERNANCE_FRAMEWORK_VERSION 51',
          'NETWORK_GOVERNANCE network',
        ])
        expect(rows.find((r) => r.entity_key === '69')?.changes).toHaveProperty('url')
        expect(rows.find((r) => r.entity_key === '7/1')?.changes).toMatchObject({
          ecosystem_id: '7',
          corporation_id: '1',
        })
      },
      f.at
    )
  })

  test('ecosystem-active-v2 seeds the new active version, its document and the acceptances (A2 normal path)', async () => {
    const f = fixture('genesis-gf-ecosystem-active-v2')
    await restart(
      f.state,
      async (trx) => {
        const rows = await genesisItems(trx, ...M3B_TYPES, 'ECOSYSTEM')
        expect(rows.map((r) => `${r.entity_type} ${r.entity_key}`).sort()).toEqual([
          'ECOSYSTEM 1',
          'ECOSYSTEM_ACCEPTANCE 1/1',
          'ECOSYSTEM_ACCEPTANCE 1/2',
          'GOVERNANCE_FRAMEWORK_DOCUMENT 70',
          'GOVERNANCE_FRAMEWORK_VERSION 51',
        ])
        expect(rows.find((r) => r.entity_type === 'ECOSYSTEM')?.changes).toMatchObject({
          active_version: 2,
          acceptance_deadline: '2026-12-19T12:00:00Z',
        })
        // the version in force takes the subject deadline
        expect(rows.find((r) => r.entity_key === '51')?.changes).toMatchObject({
          acceptance_deadline: '2026-12-19T12:00:00Z',
        })
        expect((await inForce(trx, 'governance_framework_version_v', '51')).acceptance_deadline).toBe(
          ns('2026-12-19T12:00:00Z')
        )
      },
      f.at
    )
  })
})
