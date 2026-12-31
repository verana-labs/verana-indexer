import { encodeInt64, encodeTimeNs } from '../../core/encode'
import { toNs } from '../../core/types'
import { timeText } from '../../modules/_values'
import { languageKey } from '../../modules/gf/entities'
import { atHeight, type Body, type RouteCtx } from '../framework'
import { networkAt } from './network'

type Row = Record<string, unknown>

export type Subject = 'ECOSYSTEM' | 'CORPORATION' | 'NETWORK'

const id = (v: unknown): string | null => (v === null || v === undefined ? null : encodeInt64(v as string))
const big = (v: unknown): bigint => BigInt(v as string)

// Versions of a table in force at the response block
export const versionsOf = (ctx: RouteCtx, table: string, alias: string) =>
  atHeight(ctx.db(`${table} as ${alias}`), ctx.view, { alias, current: true })

export const gfvTable = (ctx: RouteCtx) => versionsOf(ctx, 'governance_framework_version_v', 'v')

// The earliest document: lowest created, then lowest id
const earliest = (docs: Row[]): Row | undefined =>
  docs.reduce<Row | undefined>((best, d) => {
    if (best === undefined) return d
    const a = big(d.created)
    const b = big(best.created)
    if (a !== b) return a < b ? d : best
    return big(d.entry_id) < big(best.entry_id) ? d : best
  }, undefined)

// The document in the preferred language, else in the owner's language, else the earliest; no owner language for the NGF
function chosen(docs: Row[], preferred: string, ownerLanguage: string | null): Row[] {
  const inLanguage = (tag: string) => earliest(docs.filter((d) => d.language_key === languageKey(tag)))
  const one =
    inLanguage(preferred) ?? (ownerLanguage === null ? undefined : inLanguage(ownerLanguage)) ?? earliest(docs)
  return one === undefined ? [] : [one]
}

const documentOf = (d: Row): Body => ({
  id: id(d.entry_id),
  gfv_id: id(d.gfv_id),
  created: timeText(d.created),
  language: d.language,
  url: d.url,
  digest_sri: d.digest_sri,
  modified: encodeTimeNs(toNs((d.modified ?? d.created) as string), 'sub'),
  creation_fee: d.creation_fee ?? null,
})

interface Sibling {
  version: number
  activeSince: bigint | null
}

// GovernanceFrameworkVersion objects for stored rows, derived fields and documents read per page
export async function renderVersions(ctx: RouteCtx, rows: Row[], language?: string): Promise<Body[]> {
  if (rows.length === 0) return []
  const ids = rows.map((r) => String(r.entry_id))
  const docRows = (await versionsOf(ctx, 'governance_framework_document_v', 'd')
    .whereIn('d.gfv_id', ids)
    .orderBy('d.language_key')
    .orderBy('d.entry_id')
    .select(
      'd.entry_id',
      'd.gfv_id',
      'd.created',
      'd.language',
      'd.language_key',
      'd.url',
      'd.digest_sri',
      'd.modified',
      'd.creation_fee'
    )) as Row[]
  const docsOf = new Map<string, Row[]>()
  for (const d of docRows) docsOf.set(String(d.gfv_id), [...(docsOf.get(String(d.gfv_id)) ?? []), d])

  const ecosystemIds = [...new Set(rows.flatMap((r) => (r.ecosystem_id === null ? [] : [String(r.ecosystem_id)])))]
  const corporationIds = [
    ...new Set(rows.flatMap((r) => (r.corporation_id === null ? [] : [String(r.corporation_id)]))),
  ]
  const hasNetwork = rows.some((r) => r.ecosystem_id === null && r.corporation_id === null)
  const ecosystems = new Map<string, Row>(
    ecosystemIds.length === 0
      ? []
      : (
          (await versionsOf(ctx, 'ecosystem_v', 'e')
            .whereIn('e.entry_id', ecosystemIds)
            .select('e.entry_id', 'e.active_version', 'e.language')) as Row[]
        ).map((r) => [String(r.entry_id), r])
  )
  const corporations = new Map<string, Row>(
    corporationIds.length === 0
      ? []
      : (
          (await versionsOf(ctx, 'corporation_v', 'c')
            .whereIn('c.entry_id', corporationIds)
            .select('c.entry_id', 'c.active_version', 'c.language')) as Row[]
        ).map((r) => [String(r.entry_id), r])
  )

  // every version of each subject, for in_force_until
  const siblings = new Map<string, Sibling[]>()
  const add = (key: string, r: Row) =>
    siblings.set(key, [
      ...(siblings.get(key) ?? []),
      { version: Number(r.version), activeSince: r.active_since === null ? null : big(r.active_since) },
    ])
  const owned = (ownerColumn: string, owners: string[]) =>
    owners.length === 0
      ? []
      : gfvTable(ctx)
          .whereIn(`v.${ownerColumn}`, owners)
          .orderBy('v.version')
          .select('v.ecosystem_id', 'v.corporation_id', 'v.version', 'v.active_since')
  for (const r of (await owned('ecosystem_id', ecosystemIds)) as Row[]) add(`E${r.ecosystem_id}`, r)
  for (const r of (await owned('corporation_id', corporationIds)) as Row[]) add(`C${r.corporation_id}`, r)
  const network = hasNetwork ? await networkAt(ctx) : null
  if (network) {
    for (const v of network.versions) add('N', { version: v.version, active_since: v.activeSince })
  }

  return rows.map((r) => {
    const subject: Subject =
      r.ecosystem_id !== null ? 'ECOSYSTEM' : r.corporation_id !== null ? 'CORPORATION' : 'NETWORK'
    const version = Number(r.version)
    const owner =
      subject === 'ECOSYSTEM' ? ecosystems.get(String(r.ecosystem_id)) : corporations.get(String(r.corporation_id))
    const key =
      subject === 'ECOSYSTEM' ? `E${r.ecosystem_id}` : subject === 'CORPORATION' ? `C${r.corporation_id}` : 'N'
    const inForce =
      subject === 'NETWORK'
        ? network?.inForce?.version === version
        : owner !== undefined && Number(owner.active_version) === version
    const next = (siblings.get(key) ?? []).find((s) => s.version > version && s.activeSince !== null)
    const docs = docsOf.get(String(r.entry_id)) ?? []
    const shown = language === undefined ? docs : chosen(docs, language, owner ? String(owner.language) : null)
    return {
      id: id(r.entry_id),
      ecosystem_id: id(r.ecosystem_id),
      corporation_id: id(r.corporation_id),
      created: timeText(r.created),
      version,
      active_since: timeText(r.active_since),
      documents: shown.map(documentOf),
      subject,
      acceptance_deadline: timeText(r.acceptance_deadline),
      in_force: inForce,
      in_force_until: inForce || r.active_since === null || next === undefined ? null : timeText(next.activeSince),
    }
  })
}

export type GfData = 'NONE' | 'ACTIVE_ONLY' | 'ALL'
export const GF_DATA = ['NONE', 'ACTIVE_ONLY', 'ALL'] as const

// The versions of corporations or ecosystems for the `gf_data` of a Get or List method, by owner id
export async function versionsByOwner(
  ctx: RouteCtx,
  owner: 'ecosystem_id' | 'corporation_id',
  active: Map<string, number>,
  mode: GfData,
  language: string | undefined
): Promise<Map<string, Body[]>> {
  const out = new Map<string, Body[]>()
  if (mode === 'NONE' || active.size === 0) return out
  const rows = (await gfvTable(ctx)
    .whereIn(`v.${owner}`, [...active.keys()])
    .orderBy(['v.version', 'v.entry_id'].map((column) => ({ column })))
    .select('v.*')) as Row[]
  const wanted = rows.filter((r) => mode === 'ALL' || active.get(String(r[owner])) === Number(r.version))
  const rendered = await renderVersions(ctx, wanted, language)
  wanted.forEach((r, i) => {
    const list = out.get(String(r[owner])) ?? []
    list.push(rendered[i])
    out.set(String(r[owner]), list)
  })
  return out
}
