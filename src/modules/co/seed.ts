import { fieldOf } from '../../core/encode'
import { setPolicy } from '../../core/store/policy_map'
import type { EntityDef, Fields, SeedCtx, SeedRecord } from '../../core/types'
import { type Json, list, text, timeOf, unsetTime } from '../_values'
import { seedTime, versionsAtGenesis } from '../gf/first_genesis'
import {
  CORPORATION,
  CORPORATION_TYPE,
  GOVERNANCE_FRAMEWORK_DOCUMENT,
  GOVERNANCE_FRAMEWORK_DOCUMENT_TYPE,
  GOVERNANCE_FRAMEWORK_VERSION,
  GOVERNANCE_FRAMEWORK_VERSION_TYPE,
} from './entities'

export const listIn = (appState: unknown, module: string, name: string): Json[] =>
  list(fieldOf(fieldOf(appState, module), name))

// "0" stands for no id
export const idOrNull = (v: unknown): string | null => (unsetTime(v) || text(v) === '0' ? null : text(v))

const CHUNK = 2000

// An export carries no `field`: it is null for an entry the index does not hold, and a held entry keeps its own
export async function nullWhereNew(records: SeedRecord[], def: EntityDef, field: string, ctx: SeedCtx): Promise<void> {
  const own = records.filter((r) => r.entityType === def.type)
  const before = ctx.genesis.initialHeight - 1
  for (let at = 0; at < own.length; at += CHUNK) {
    const chunk = own.slice(at, at + CHUNK)
    const ids = chunk.map((r) => Number(r.key))
    const held = before < 1 ? new Map<number, unknown>() : await ctx.store.getMany(ctx.trx, def, ids, before)
    for (const r of chunk) if (!held.has(Number(r.key))) r.fields[field] = null
  }
}

// The framework versions and documents of a genesis
export async function nullFrameworkExtras(records: SeedRecord[], ctx: SeedCtx): Promise<void> {
  await nullWhereNew(records, GOVERNANCE_FRAMEWORK_VERSION, 'acceptance_deadline', ctx)
  await nullWhereNew(records, GOVERNANCE_FRAMEWORK_DOCUMENT, 'creation_fee', ctx)
}

function corporationRecord(c: Json): SeedRecord {
  const created = timeOf(c.created)
  if (created === null) throw new Error(`genesis corporation ${text(c.id)} has no created time`)
  const fields: Fields = {
    id: text(c.id),
    policy_address: text(c.policy_address).toLowerCase(),
    created,
    language: text(c.language),
    vs_id: idOrNull(c.vs_id),
    active_version: Number(c.active_version),
    sponsor_corporation_id: idOrNull(c.sponsor_corporation_id),
    accepted_ngf_version: Number(c.accepted_ngf_version),
    acceptance_deadline: timeOf(c.acceptance_deadline),
  }
  return { entityType: CORPORATION_TYPE, key: text(c.id), fields }
}

// A version or document created at genesis takes the genesis time for an unset time
export const versionRecord = (v: Json, genesisTimeNs: bigint, atGenesis: Set<string>): SeedRecord => {
  const first = atGenesis.has(text(v.id))
  const created = seedTime(v.created, genesisTimeNs, first)
  if (created === null) throw new Error(`genesis version ${text(v.id)} has no created time`)
  return {
    entityType: GOVERNANCE_FRAMEWORK_VERSION_TYPE,
    key: text(v.id),
    fields: {
      id: text(v.id),
      ecosystem_id: idOrNull(v.ecosystem_id),
      corporation_id: idOrNull(v.corporation_id),
      created,
      version: Number(v.version),
      active_since: seedTime(v.active_since, genesisTimeNs, first),
    },
  }
}

export const documentRecord = (d: Json, genesisTimeNs: bigint, atGenesis: Set<string>): SeedRecord => {
  const created = seedTime(d.created, genesisTimeNs, atGenesis.has(text(d.gfv_id)))
  if (created === null) throw new Error(`genesis document ${text(d.id)} has no created time`)
  return {
    entityType: GOVERNANCE_FRAMEWORK_DOCUMENT_TYPE,
    key: text(d.id),
    fields: {
      id: text(d.id),
      gfv_id: text(d.gfv_id),
      created,
      language: text(d.language),
      url: text(d.url),
      digest_sri: text(d.digest_sri),
    },
  }
}

// Versions of corporations only: the network and ecosystem versions belong to the gf and ec seeders
function versionRecords(appState: unknown, genesisTimeNs: bigint): SeedRecord[] {
  const atGenesis = versionsAtGenesis(appState)
  return listIn(appState, 'gf', 'versions')
    .filter((v) => idOrNull(v.corporation_id) !== null)
    .map((v) => versionRecord(v, genesisTimeNs, atGenesis))
}

function documentRecords(appState: unknown, versions: SeedRecord[], genesisTimeNs: bigint): SeedRecord[] {
  const atGenesis = versionsAtGenesis(appState)
  const own = new Set(versions.map((v) => v.key))
  return listIn(appState, 'gf', 'documents')
    .filter((d) => own.has(text(d.gfv_id)))
    .map((d) => documentRecord(d, genesisTimeNs, atGenesis))
}

// Genesis corporations with their framework versions and documents; each corporation's policy is mapped to its group
export async function seedCorporations(appState: unknown, ctx: SeedCtx): Promise<SeedRecord[]> {
  const corporations = listIn(appState, 'co', 'corporations').map(corporationRecord)
  const groupOf = new Map(
    listIn(appState, 'group', 'group_policies').map((p) => [text(p.address).toLowerCase(), Number(p.group_id)])
  )
  for (const record of corporations) {
    const policy = text(record.fields.policy_address)
    const group = groupOf.get(policy.toLowerCase())
    if (group === undefined) continue
    await setPolicy(ctx.trx, {
      policyAddress: policy,
      groupId: group,
      corporationId: Number(record.key),
      height: ctx.genesis.initialHeight,
    })
  }
  const versions = versionRecords(appState, ctx.genesis.genesisTimeNs)
  const records = [...corporations, ...versions, ...documentRecords(appState, versions, ctx.genesis.genesisTimeNs)]
  await nullWhereNew(records, CORPORATION, 'creation_fee', ctx)
  await nullFrameworkExtras(records, ctx)
  return records
}
