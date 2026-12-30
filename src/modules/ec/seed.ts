import { type Fields, type SeedCtx, type SeedRecord, type Trx, toRowNumber, type Version } from '../../core/types'
import { type Json, text, timeOf } from '../_values'
import { documentRecord, idOrNull, listIn, nullFrameworkExtras, versionRecord } from '../co/seed'
import { versionsAtGenesis } from '../gf/first_genesis'
import { ECOSYSTEM, ECOSYSTEM_TYPE } from './entities'
import { closeVsRow, ECOSYSTEM_VS_HISTORY, openVsRow } from './vs_history'

const CHUNK = 2000

const exportedOf = (appState: unknown): Json[] => listIn(appState, 'ec', 'ecosystems')

function ecosystemRecord(e: Json, live: Version | null): SeedRecord {
  const created = timeOf(e.created)
  if (created === null) throw new Error(`genesis ecosystem ${text(e.id)} has no created time`)
  const archived = e.archived === true
  const fields: Fields = {
    id: text(e.id),
    vs_id: text(e.vs_id),
    created,
    archived,
    language: text(e.language),
    active_version: Number(e.active_version),
    acceptance_deadline: timeOf(e.acceptance_deadline),
  }
  // The export has neither: an ecosystem the index already holds keeps its creation fee, and its archive time while
  // the flag is the same; one archived in the genesis has none
  if (live === null) Object.assign(fields, { archived_at: null, creation_fee: null })
  else fields.archived_at = live.fields.archived === archived ? (live.fields.archived_at as bigint | null) : null
  return { entityType: ECOSYSTEM_TYPE, key: text(e.id), fields }
}

// Genesis ecosystems, then the versions and documents of the ecosystems (their field set belongs to the gf module)
export async function seedEcosystems(appState: unknown, ctx: SeedCtx): Promise<SeedRecord[]> {
  const ecosystems: SeedRecord[] = []
  const exported = exportedOf(appState)
  for (let at = 0; at < exported.length; at += CHUNK) {
    const chunk = exported.slice(at, at + CHUNK)
    const held =
      ctx.genesis.initialHeight <= 1
        ? new Map<number, Version>()
        : await ctx.store.getMany(
            ctx.trx,
            ECOSYSTEM,
            chunk.map((e) => Number(e.id)),
            ctx.genesis.initialHeight - 1
          )
    for (const e of chunk) ecosystems.push(ecosystemRecord(e, held.get(Number(e.id)) ?? null))
  }
  const { genesisTimeNs } = ctx.genesis
  const atGenesis = versionsAtGenesis(appState)
  const versions = listIn(appState, 'gf', 'versions')
    .filter((v) => idOrNull(v.ecosystem_id) !== null)
    .map((v) => versionRecord(v, genesisTimeNs, atGenesis))
  const own = new Set(versions.map((v) => v.key))
  const documents = listIn(appState, 'gf', 'documents')
    .filter((d) => own.has(text(d.gfv_id)))
    .map((d) => documentRecord(d, genesisTimeNs, atGenesis))
  const records = [...ecosystems, ...versions, ...documents]
  await nullFrameworkExtras(records, ctx)
  return records
}

interface Exported {
  id: number
  vsId: number
  created: bigint
}

// One open `ecosystem_vs_history` row per ecosystem: the first at `created`, and, for an ecosystem whose exported
// `vs_id` differs from its open row (restart step 4), the old row closed at `genesis_time` with no window
async function syncRows(trx: Trx, ecosystems: Exported[], height: number, genesisTime: bigint): Promise<void> {
  for (let at = 0; at < ecosystems.length; at += CHUNK) {
    const chunk = ecosystems.slice(at, at + CHUNK)
    const ids = chunk.map((e) => String(e.id))
    const open = new Map<number, number>()
    for (const r of await trx(ECOSYSTEM_VS_HISTORY).whereIn('ecosystem_id', ids).whereNull('until_at')) {
      open.set(toRowNumber(r.ecosystem_id as string), toRowNumber(r.vs_id as string))
    }
    const known = new Set<number>()
    for (const r of await trx(ECOSYSTEM_VS_HISTORY).whereIn('ecosystem_id', ids).distinct('ecosystem_id')) {
      known.add(toRowNumber(r.ecosystem_id as string))
    }
    for (const e of chunk) {
      const current = open.get(e.id)
      if (current === e.vsId) continue
      if (current !== undefined) {
        await closeVsRow(trx, { ecosystemId: e.id, at: genesisTime, height, transitionUntil: null })
        await openVsRow(trx, { ecosystemId: e.id, vsId: e.vsId, at: genesisTime, height })
      } else {
        const first = !known.has(e.id)
        await openVsRow(trx, { ecosystemId: e.id, vsId: e.vsId, at: first ? e.created : genesisTime, height })
      }
    }
  }
}

// An ecosystem is never deleted: one the index holds that the export lacks means the history is incomplete
async function checkNoneMissing(trx: Trx, exported: Set<number>): Promise<void> {
  const rows = (await trx('ecosystem_v').whereNull('valid_to').select('entry_id')) as { entry_id: string }[]
  const missing = rows.map((r) => toRowNumber(r.entry_id)).filter((id) => !exported.has(id))
  if (missing.length > 0) {
    throw new Error(`history incomplete: ecosystems ${missing.join(', ')} are indexed but not in the exported genesis`)
  }
}

// The identifier rows, before the GENESIS items that link them; a restart only touches an ecosystem that moved
export async function seedVsRows(appState: unknown, ctx: SeedCtx): Promise<void> {
  const exported = exportedOf(appState).map((e) => ({
    id: Number(e.id),
    vsId: Number(e.vs_id),
    created: timeOf(e.created) as bigint,
  }))
  await checkNoneMissing(ctx.trx, new Set(exported.map((e) => e.id)))
  await syncRows(ctx.trx, exported, ctx.genesis.initialHeight, ctx.genesis.genesisTimeNs)
}
