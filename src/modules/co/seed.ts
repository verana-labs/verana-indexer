import { fieldOf } from '../../core/encode'
import { setPolicy } from '../../core/store/policy_map'
import type { Fields, SeedCtx, SeedRecord } from '../../core/types'
import { type Json, list, text, timeOf, unsetTime } from '../_values'
import { CORPORATION_TYPE, GOVERNANCE_FRAMEWORK_DOCUMENT_TYPE, GOVERNANCE_FRAMEWORK_VERSION_TYPE } from './entities'

export const listIn = (appState: unknown, module: string, name: string): Json[] =>
  list(fieldOf(fieldOf(appState, module), name))

// "0" stands for no id
export const idOrNull = (v: unknown): string | null => (unsetTime(v) || text(v) === '0' ? null : text(v))

function corporationRecord(c: Json): SeedRecord {
  const created = timeOf(c.created)
  if (created === null) throw new Error(`genesis corporation ${text(c.id)} has no created time`)
  const fields: Fields = {
    id: text(c.id),
    policy_address: text(c.policy_address),
    created,
    language: text(c.language),
    vs_id: text(c.vs_id),
    active_version: Number(c.active_version),
    sponsor_corporation_id: idOrNull(c.sponsor_corporation_id),
    accepted_ngf_version: Number(c.accepted_ngf_version),
    acceptance_deadline: timeOf(c.acceptance_deadline),
  }
  return { entityType: CORPORATION_TYPE, key: text(c.id), fields }
}

export const versionRecord = (v: Json): SeedRecord => ({
  entityType: GOVERNANCE_FRAMEWORK_VERSION_TYPE,
  key: text(v.id),
  fields: {
    id: text(v.id),
    ecosystem_id: idOrNull(v.ecosystem_id),
    corporation_id: idOrNull(v.corporation_id),
    created: timeOf(v.created),
    version: Number(v.version),
    active_since: timeOf(v.active_since),
    acceptance_deadline: timeOf(v.acceptance_deadline),
  },
})

export const documentRecord = (d: Json): SeedRecord => ({
  entityType: GOVERNANCE_FRAMEWORK_DOCUMENT_TYPE,
  key: text(d.id),
  fields: {
    id: text(d.id),
    gfv_id: text(d.gfv_id),
    created: timeOf(d.created),
    language: text(d.language),
    url: text(d.url),
    digest_sri: text(d.digest_sri),
  },
})

// Versions of corporations only: the network and ecosystem versions belong to later modules
function versionRecords(appState: unknown): SeedRecord[] {
  return listIn(appState, 'gf', 'versions')
    .filter((v) => idOrNull(v.corporation_id) !== null)
    .map(versionRecord)
}

function documentRecords(appState: unknown, versions: SeedRecord[]): SeedRecord[] {
  const own = new Set(versions.map((v) => v.key))
  return listIn(appState, 'gf', 'documents')
    .filter((d) => own.has(text(d.gfv_id)))
    .map(documentRecord)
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
  const versions = versionRecords(appState)
  return [...corporations, ...versions, ...documentRecords(appState, versions)]
}
