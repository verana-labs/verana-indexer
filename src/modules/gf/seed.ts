import { fieldOf } from '../../core/encode'
import type { SeedCtx, SeedRecord, Trx } from '../../core/types'
import { list, text, timeOf } from '../_values'
import { documentRecord, idOrNull, listIn, versionRecord } from '../co/seed'
import {
  ECOSYSTEM_ACCEPTANCE_TYPE,
  GOVERNANCE_FRAMEWORK_VERSION,
  GOVERNANCE_FRAMEWORK_VERSION_TYPE,
  NETWORK_GOVERNANCE_TYPE,
  NETWORK_KEY,
} from './entities'
import { versionsAtGenesis } from './first_genesis'
import { seedGfParams } from './params'

const isNetwork = (row: { ecosystem_id?: unknown; corporation_id?: unknown }): boolean =>
  idOrNull(row.ecosystem_id) === null && idOrNull(row.corporation_id) === null

const networkOf = (appState: unknown) => fieldOf(fieldOf(appState, 'gf'), 'network_governance')

const listedVersions = (appState: unknown): string[] =>
  list(fieldOf(networkOf(appState), 'network_governance_framework_versions')).map(text)

// Versions, documents and acceptances are never deleted: an indexed one the export lacks means the history is incomplete
async function checkNoneMissing(trx: Trx, appState: unknown): Promise<void> {
  const missing: string[] = []
  const sets: [string, string, Set<string>][] = [
    [
      'governance_framework_version_v',
      'governance framework version',
      new Set(listIn(appState, 'gf', 'versions').map((v) => text(v.id))),
    ],
    [
      'governance_framework_document_v',
      'governance framework document',
      new Set(listIn(appState, 'gf', 'documents').map((d) => text(d.id))),
    ],
  ]
  for (const [table, name, exported] of sets) {
    const rows = (await trx(table).whereNull('valid_to').select('entry_id')) as { entry_id: string }[]
    for (const r of rows) if (!exported.has(String(r.entry_id))) missing.push(`${name} ${r.entry_id}`)
  }
  const accepted = new Set(
    listIn(appState, 'gf', 'ecosystem_acceptances').map((a) => `${text(a.ecosystem_id)}/${text(a.corporation_id)}`)
  )
  const keys = (await trx('ecosystem_acceptance_keys').where('live', true).select('key')) as { key: string }[]
  for (const k of keys) if (!accepted.has(k.key)) missing.push(`ecosystem acceptance ${k.key}`)
  if (missing.length > 0) {
    throw new Error(`history incomplete: ${missing.join(', ')} indexed but not in the exported genesis`)
  }
}

// Network versions and documents, acceptances, the network framework and the params
export async function seedGf(appState: unknown, ctx: SeedCtx): Promise<SeedRecord[]> {
  const { genesisTimeNs } = ctx.genesis
  const atGenesis = versionsAtGenesis(appState)
  const versions = listIn(appState, 'gf', 'versions')
    .filter(isNetwork)
    .map((v) => versionRecord(v, genesisTimeNs, atGenesis))
  const own = new Set(versions.map((v) => v.key))
  const documents = listIn(appState, 'gf', 'documents')
    .filter((d) => own.has(text(d.gfv_id)))
    .map((d) => documentRecord(d, genesisTimeNs, atGenesis))
  const acceptances = listIn(appState, 'gf', 'ecosystem_acceptances').map((a): SeedRecord => {
    const accepted = timeOf(a.accepted)
    if (accepted === null)
      throw new Error(`genesis acceptance ${text(a.ecosystem_id)}/${text(a.corporation_id)} has no time`)
    return {
      entityType: ECOSYSTEM_ACCEPTANCE_TYPE,
      key: `${text(a.ecosystem_id)}/${text(a.corporation_id)}`,
      fields: {
        ecosystem_id: text(a.ecosystem_id),
        corporation_id: text(a.corporation_id),
        version: Number(a.version),
        accepted,
      },
    }
  })
  const network = networkOf(appState)
  const framework: SeedRecord = {
    entityType: NETWORK_GOVERNANCE_TYPE,
    key: NETWORK_KEY,
    fields: {
      network_governance_framework_versions: listedVersions(appState),
      ngf_acceptance_deadline: timeOf(fieldOf(network, 'ngf_acceptance_deadline')),
    },
  }
  return [...seedGfParams(appState), ...versions, ...documents, ...acceptances, framework]
}

interface Target {
  id: string
  deadline: bigint | null
}

// The version in force of each exported subject and the deadline the export holds for the subject
function targetsOf(appState: unknown, versions: SeedRecord[], warn: (message: string) => void): Target[] {
  const out: Target[] = []
  const byOwner = new Map<string, SeedRecord>()
  for (const v of versions) {
    for (const owner of ['ecosystem_id', 'corporation_id'] as const) {
      const id = v.fields[owner]
      if (id === null || id === undefined) continue
      const key = `${owner}:${text(id)}:${Number(v.fields.version)}`
      if (!byOwner.has(key)) byOwner.set(key, v)
    }
  }
  const of = (owner: 'ecosystem_id' | 'corporation_id', id: string, active: number, deadline: bigint | null) => {
    const hit = byOwner.get(`${owner}:${id}:${active}`)
    if (hit) out.push({ id: hit.key, deadline })
    else warn(`${owner.replace('_id', '')} ${id} has active_version ${active} and no version row`)
  }
  for (const c of listIn(appState, 'co', 'corporations'))
    of('corporation_id', text(c.id), Number(c.active_version), timeOf(c.acceptance_deadline))
  for (const e of listIn(appState, 'ec', 'ecosystems'))
    of('ecosystem_id', text(e.id), Number(e.active_version), timeOf(e.acceptance_deadline))
  const byId = new Map(versions.map((v) => [v.key, v]))
  const active = listedVersions(appState).filter((id) => byId.get(id)?.fields.active_since != null)
  const last = active[active.length - 1]
  if (last !== undefined)
    out.push({ id: last, deadline: timeOf(fieldOf(networkOf(appState), 'ngf_acceptance_deadline')) })
  return out
}

// The version in force of a subject takes the exported deadline; an indexed row is updated without an item
export async function seedDeadlines(appState: unknown, ctx: SeedCtx): Promise<void> {
  await checkNoneMissing(ctx.trx, appState)
  const { initialHeight } = ctx.genesis
  const versions = ctx.seeded(GOVERNANCE_FRAMEWORK_VERSION_TYPE)
  const byId = new Map(versions.map((v) => [v.key, v]))
  for (const target of targetsOf(appState, versions, (m) => ctx.log.warn(`gf genesis: ${m}`))) {
    const current = await ctx.store.get(ctx.trx, GOVERNANCE_FRAMEWORK_VERSION, Number(target.id), initialHeight - 1)
    if (current === null) {
      if (target.deadline !== null) (byId.get(target.id) as SeedRecord).fields.acceptance_deadline = target.deadline
    } else if (current.fields.acceptance_deadline !== target.deadline) {
      await ctx.store.write(ctx.trx, GOVERNANCE_FRAMEWORK_VERSION, Number(target.id), initialHeight, {
        acceptance_deadline: target.deadline,
      })
    }
  }
}
