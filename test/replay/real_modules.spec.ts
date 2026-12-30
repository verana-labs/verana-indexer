import { describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import { VPR_MODULES } from '../../src/core/apply/event_key'
import { loadRegistry, type Registry } from '../../src/core/registry'
import { canonicalAccount } from '../../src/modules/poa/keys'
import { replayRecordings } from '../../src/scripts/replay'
import { openTestDb, type TestDb } from '../db/core/harness'
import { RECORDING_SETS } from '../helper/recordings'
import { normalise, type Params, paramsAt, readRecording } from './recorded_params'
import { genesisState, readRecordingSet, vprIdOf } from './recording_set'

const MODULES = ['ac', 'co', 'cs', 'de', 'di', 'ds', 'ec', 'gf', 'td', 'vs', 'xr']
const WALL_CLOCK = ['processed_at_ns', 'heartbeat_at_ns', 'stopped_at', 'last_error']

// genesis, around and at each update of the recordings, last of segment 1, first and last of segment 2
function heightsOf(
  recordings: Awaited<ReturnType<typeof readRecording>>[],
  first: number,
  last: number,
  restart: number
) {
  const out = new Set<number>([first, last, restart - 1, restart])
  for (const u of recordings.flatMap((r) => r.updates)) for (const h of [u.height - 1, u.height]) out.add(h)
  return [...out].filter((h) => h >= first && h <= last).sort((a, b) => a - b)
}

// Accounts of the genesis validators with tokens and no hold: the seats the genesis opens
async function seatedAccounts(state: Awaited<ReturnType<typeof genesisState>>): Promise<string[]> {
  const poa = state.poa as { holds?: { validator_address: string }[] } | undefined
  const held = new Set((poa?.holds ?? []).map((h) => canonicalAccount(h.validator_address)))
  const staking = state.staking as { validators?: { operator_address: string; tokens: string }[] }
  return (staking.validators ?? [])
    .filter((v) => BigInt(v.tokens) > BigInt(0))
    .map((v) => canonicalAccount(v.operator_address) as string)
    .filter((a) => !held.has(a))
}

type Json = Record<string, unknown>
const listOf = (state: Awaited<ReturnType<typeof genesisState>>, module: string, name: string): Json[] => {
  const value = (state[module] as Json | undefined)?.[name]
  return Array.isArray(value) ? (value as Json[]) : []
}

async function allVersions(state: Awaited<ReturnType<typeof genesisState>>): Promise<string[]> {
  return listOf(state, 'gf', 'versions').map((v) => String(v.id))
}

async function allDocuments(state: Awaited<ReturnType<typeof genesisState>>): Promise<string[]> {
  return listOf(state, 'gf', 'documents').map((d) => String(d.id))
}

async function replay(registry: Registry, files: string[]) {
  const t = await openTestDb({}, [...registry.entities.values()].flat())
  const results = await replayRecordings({ db: t.db, registry, files, commitBlocks: 500 })
  return { t, results }
}

// Params of a module in force after block `height`, read straight from the version table
async function storedParams(db: Knex, registry: Registry, module: string, height: number): Promise<Params> {
  const def = registry.defFor('MODULE_PARAMS', module)
  if (!def) throw new Error(`no MODULE_PARAMS def for ${module}`)
  const row = await db(`module_params_${module}_v`)
    .where('valid_from', '<=', height)
    .andWhere((q) => q.whereNull('valid_to').orWhere('valid_to', '>', height))
    .first()
  const out: Params = {}
  // a hidden field is no param of the node
  const hidden = new Set(def.hidden ?? [])
  for (const f of def.fields) if (!hidden.has(f.name)) out[f.name] = row[f.column ?? f.name]
  return normalise(out) as Params
}

// Every table of the schema, rows as sorted JSON, wall-clock columns left out
async function snapshot(t: TestDb): Promise<Record<string, string[]>> {
  const tables = (
    await t.db.raw(
      `SELECT table_name FROM information_schema.tables WHERE table_schema = ? AND table_type = 'BASE TABLE' ORDER BY 1`,
      [t.schema]
    )
  ).rows.map((r: { table_name: string }) => r.table_name)
  const out: Record<string, string[]> = {}
  for (const table of tables) {
    const rows = (await t.db(table).select()) as Record<string, unknown>[]
    out[table] = rows
      .map((r) => {
        for (const c of WALL_CLOCK) delete r[c]
        return JSON.stringify(r)
      })
      .sort()
  }
  return out
}

describe('real modules over the recordings', () => {
  test.each(RECORDING_SETS)(
    'segment 1 then segment 2: closed world, params, restart compare, determinism (%s)',
    async (_name, dir) => {
      const set = await readRecordingSet(dir)
      const files = [set.seg1.file, set.seg2.file]
      const [one, two] = [set.seg1, set.seg2]
      const genesis1 = await genesisState(one.file)
      const vprId = await vprIdOf(one.file)
      const registry = await loadRegistry()
      const a = await replay(registry, files)
      const b = await replay(registry, files)
      try {
        for (const r of [a, b])
          expect(r.results.map((x) => [x.status, x.blocks, x.error])).toEqual([
            ['done', one.blocks, null],
            ['done', two.blocks, null],
          ])

        expect(await a.t.db('segments').orderBy('seq')).toMatchObject([
          {
            seq: 1,
            chain_id: one.chainId,
            kind: 'FIRST',
            initial_height: String(one.initialHeight),
            last_height: String(one.last),
            vpr_id: vprId,
          },
          {
            seq: 2,
            chain_id: two.chainId,
            kind: 'EXPORTED',
            initial_height: String(two.initialHeight),
            last_height: null,
            vpr_id: vprId,
          },
        ])
        expect(await a.t.db('indexer_state').first()).toMatchObject({
          history_complete: true,
          vpr_id: vprId,
          processed_height: String(two.last),
          chain_applied_height: String(two.last),
          last_error: null,
        })

        // the export equals the segment 1 state: the compare finds nothing to write at the restart, but for the
        // corporations whose fields of other modules are not indexed yet
        const first = String(one.initialHeight)
        const genesis = await a.t
          .db('activity_items')
          .where('origin', 'GENESIS')
          .select('entity_type', 'entity_key', 'height')
        expect(
          genesis
            .filter((i) => i.height === first)
            .map((i) => [i.entity_type, i.entity_key, i.height])
            .sort()
        ).toEqual(
          [
            ...MODULES.map((m) => ['MODULE_PARAMS', m, first]),
            ...(await seatedAccounts(genesis1)).map((a) => ['VALIDATOR', a, first]),
            ...(genesis1.vs?.verifiable_services ?? []).map((v) => ['VERIFIABLE_SERVICE', v.id, first]),
            ...listOf(genesis1, 'co', 'corporations').map((c) => ['CORPORATION', String(c.id), first]),
            ...(await allVersions(genesis1)).map((v) => ['GOVERNANCE_FRAMEWORK_VERSION', v, first]),
            ...(await allDocuments(genesis1)).map((d) => ['GOVERNANCE_FRAMEWORK_DOCUMENT', d, first]),
            ...listOf(genesis1, 'gf', 'ecosystem_acceptances').map((a) => [
              'ECOSYSTEM_ACCEPTANCE',
              `${a.ecosystem_id}/${a.corporation_id}`,
              first,
            ]),
            ['NETWORK_GOVERNANCE', 'network', first],
            ...listOf(genesis1, 'group', 'groups').map((g) => ['GROUP', String(g.id), first]),
            ...listOf(genesis1, 'xr', 'exchange_rates').map((r) => ['EXCHANGE_RATE', String(r.id), first]),
            ...listOf(genesis1, 'xr', 'exchange_rate_authorizations').map((a) => [
              'EXCHANGE_RATE_AUTHORIZATION',
              `${a.xr_id}/${a.feeder}`,
              first,
            ]),
          ].sort()
        )
        const restart = String(two.initialHeight)
        const CO_ENTITIES = [
          'CORPORATION',
          'ECOSYSTEM',
          'GOVERNANCE_FRAMEWORK_VERSION',
          'GOVERNANCE_FRAMEWORK_DOCUMENT',
          'DIGEST',
          // jail by liveness has no event; the export carries it
          'VALIDATOR',
        ]
        // the entities an edited export changes, removes or adds
        if (set.exportFile.endsWith('-edited.json'))
          CO_ENTITIES.push(
            'ACCREDITATION',
            'GROUP',
            'PARTICIPATION_TRUST_DEPOSIT',
            'TRUST_DEPOSIT',
            'VERIFIABLE_SERVICE'
          )
        for (const i of genesis.filter((g) => g.height !== first)) {
          expect([CO_ENTITIES.includes(i.entity_type), i.height]).toEqual([true, restart])
        }

        const skips = await a.t.db('event_skips')
        expect(skips.filter((s) => s.kind === 'LISTED').length).toBeGreaterThan(0)
        for (const s of skips) {
          const listed = registry.skips.has(`${s.event_module}/${s.event_type}`)
          expect([s.event_module, s.kind, listed]).toEqual([s.event_module, listed ? 'LISTED' : 'OTHER', listed])
          if (s.kind === 'OTHER') expect(VPR_MODULES.has(s.event_module)).toBe(false)
        }

        const recordings = await Promise.all(files.map(readRecording))
        for (const height of heightsOf(recordings, one.first, two.last, two.initialHeight)) {
          const want = paramsAt(recordings, height)
          for (const m of MODULES)
            expect([height, m, await storedParams(a.t.db, registry, m, height)]).toEqual([height, m, want[m]])
        }

        expect(await snapshot(a.t)).toEqual(await snapshot(b.t))
      } finally {
        await a.t.close()
        await b.t.close()
      }
    },
    600000
  )
})
