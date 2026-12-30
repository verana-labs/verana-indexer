import { encodeInt64, encodeTimeNs } from '../../core/encode'
import { asChainProxy } from '../../core/proxy'
import { columnOf, persistedFields } from '../../core/store/entity_table'
import { VersionStore } from '../../core/store/store'
import { fromDb } from '../../core/store/values'
import { type Db, type Fields, type Json, toRowNumber, type Version } from '../../core/types'
import { VERIFIABLE_SERVICE } from '../../modules/vs/entities'
import { formerRowsOf, type VidHistoryRow } from '../../modules/vs/vid_history'
import { renderFeeGrants } from '../delegation/fee_grant_view'
import { countersAt } from '../exchange/counters'
import { atHeight, type Body, modifiedOf, type RouteCtx, responseTimeNs } from '../framework'
import { rolesOf } from '../participants/roles'

export const store = new VersionStore()

const time = (ns: bigint | null): string | null => (ns === null ? null : encodeTimeNs(ns, 'sub'))
const height = (h: number | null): string | null => (h === null ? null : encodeInt64(h))

// A row as the response block sees it: the fields of the identifier history
export const rowFields = (row: VidHistoryRow): Body => ({
  vid: row.vid,
  acquired_at: time(row.acquiredAt),
  acquired_height: height(row.acquiredHeight),
  replaced_at: time(row.replacedAt),
  replaced_height: height(row.replacedHeight),
  transition_until: time(row.transitionUntil),
})

// Version of the row of a version table
export function fieldsOfRow(row: Record<string, unknown>): Fields {
  const fields: Fields = {}
  for (const f of persistedFields(VERIFIABLE_SERVICE)) fields[f.name] = fromDb(f.sql, row[columnOf(f)])
  return fields
}

export const versionOfRow = (row: Record<string, unknown>): Version => ({
  entryId: toRowNumber(row.entry_id as string),
  key: String(row.entry_id),
  validFrom: toRowNumber(row.valid_from as string),
  validTo: row.valid_to === null ? null : toRowNumber(row.valid_to as string),
  fields: fieldsOfRow(row),
})

// The creation fee of each registered entry, from its registration event; a corporation's own entry and a seeded one
// have none
async function creationFeesOf(db: Db, ids: number[], at: number): Promise<Map<number, Json>> {
  const out = new Map<number, Json>()
  if (ids.length === 0) return out
  const rows = (await db('activity_items')
    .where('entity_type', 'VERIFIABLE_SERVICE')
    .whereIn('entity_key', ids.map(String))
    .where('event_type', 'register_verifiable_service')
    .where('height', '<=', String(at))
    .whereRaw("attributes->>'creation_fee' IS NOT NULL")
    .distinctOn('entity_key')
    .orderBy([{ column: 'entity_key' }, { column: 'id' }])
    .select('entity_key', db.raw("attributes->>'creation_fee' as creation_fee"))) as {
    entity_key: string
    creation_fee: string
  }[]
  for (const r of rows) out.set(Number(r.entity_key), { denom: 'uvna', amount: encodeInt64(r.creation_fee) })
  return out
}

// Entries that are the `vs_id` of their owner at the response block
async function identifiersOf(ctx: RouteCtx, versions: Version[]): Promise<Set<number>> {
  const owners = [...new Set(versions.map((v) => String(v.fields.corporation_id)))]
  const out = new Set<number>()
  if (owners.length === 0) return out
  const own = new Map(versions.map((v) => [v.entryId, String(v.fields.corporation_id)]))
  const rows = (await ctx
    .db('corporation_v')
    .whereIn('entry_id', owners)
    .where('valid_from', '<=', ctx.height)
    .where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', ctx.height))
    .select('entry_id', 'vs_id')) as { entry_id: string; vs_id: string }[]
  const vsOf = new Map(rows.map((r) => [String(r.entry_id), Number(r.vs_id)]))
  for (const [entry, owner] of own) if (vsOf.get(owner) === entry) out.add(entry)
  return out
}

// Ecosystems whose `vs_id` is each entry at the response block, ascending
async function ecosystemIdsOf(ctx: RouteCtx, ids: number[]): Promise<Map<number, string[]>> {
  const out = new Map<number, string[]>()
  if (ids.length === 0) return out
  const rows = (await atHeight(ctx.db('ecosystem_v as e'), ctx.view, { alias: 'e', current: true })
    .whereIn('e.vs_id', ids.map(String))
    .orderBy('e.entry_id')
    .select('e.entry_id', 'e.vs_id')) as { entry_id: string; vs_id: string }[]
  for (const r of rows) {
    const list = out.get(Number(r.vs_id)) ?? []
    list.push(encodeInt64(r.entry_id))
    out.set(Number(r.vs_id), list)
  }
  return out
}

// `budget` of the node at the response block; null when there is none or the node does not answer in time
async function budgetOf(ctx: RouteCtx, id: number): Promise<Json> {
  const proxy = asChainProxy(ctx.proxy)
  if (!proxy) return null
  const answer = await proxy.client.get<{ budget?: Json }>(`/vs/v1/get?id=${id}`, ctx.height, {
    deadline: ctx.deadline,
  })
  return answer?.budget ?? null
}

// The live VS_ACCOUNT fee grant of each entry that has a `vs_account`, keyed `<corporation>/<account>`
export async function feeAllowancesOf(ctx: RouteCtx, versions: Version[]): Promise<Map<string, Body>> {
  const pairs = versions
    .filter((v) => v.fields.vs_account !== '')
    .map((v) => [String(v.fields.corporation_id), String(v.fields.vs_account).toLowerCase()])
  const out = new Map<string, Body>()
  if (pairs.length === 0) return out
  const rows = (await atHeight(ctx.db('fee_grant_v as v'), ctx.view, { alias: 'v', current: true })
    .where('v.kind', 'VS_ACCOUNT')
    .where('v.deleted', false)
    .whereIn('v.grantor_corporation_id', [...new Set(pairs.map((p) => p[0]))])
    .whereIn('v.grantee', [...new Set(pairs.map((p) => p[1]))])
    .select('v.*')) as Record<string, unknown>[]
  const wanted = new Set(pairs.map((p) => p.join('/')))
  const matching = rows.filter((r) => wanted.has(`${r.grantor_corporation_id}/${r.grantee}`))
  const rendered = await renderFeeGrants(ctx, matching)
  for (const [i, r] of matching.entries()) out.set(`${r.grantor_corporation_id}/${r.grantee}`, rendered[i])
  return out
}

// VerifiableService objects, in the order of `versions`, as of the response block
export async function renderServices(ctx: RouteCtx, versions: Version[]): Promise<Body[]> {
  const ids = versions.map((v) => v.entryId)
  const at = await responseTimeNs(ctx)
  const former = new Map<number, VidHistoryRow[]>()
  for (const row of await formerRowsOf(ctx.db, ids, ctx.height, at)) {
    const list = former.get(row.vsId) ?? []
    list.push(row)
    former.set(row.vsId, list)
  }
  const fees = await creationFeesOf(ctx.db, ids, ctx.height)
  const identifiers = await identifiersOf(ctx, versions)
  const ecosystems = await ecosystemIdsOf(ctx, ids)
  const allowances = await feeAllowancesOf(ctx, versions)
  const roles = await rolesOf(ctx, ids)
  const counted = await countersAt(ctx.db, 'VERIFIABLE_SERVICE', ids, ctx.height)
  const budgets = new Map<number, Json>()
  await Promise.all(
    versions
      .filter((v) => Array.isArray(v.fields.msg_types) && v.fields.msg_types.length > 0)
      .map(async (v) => budgets.set(v.entryId, await budgetOf(ctx, v.entryId)))
  )
  const encoded = (v: Version, name: string): Json => {
    const field = VERIFIABLE_SERVICE.fields.find((f) => f.name === name)
    return (field as NonNullable<typeof field>).encode(v.fields[name])
  }
  return versions.map((v) => ({
    id: encoded(v, 'id'),
    corporation_id: encoded(v, 'corporation_id'),
    vid: v.fields.vid as string,
    reserved_vid: (v.fields.reserved_vid ?? null) as string | null,
    vs_account: v.fields.vs_account as string,
    msg_types: v.fields.msg_types as string[],
    period: encoded(v, 'period'),
    spend_limit: v.fields.spend_limit as Json,
    fee_spend_limit: v.fields.fee_spend_limit as Json,
    created: encoded(v, 'created'),
    modified: modifiedOf(v.fields),
    creation_fee: fees.get(v.entryId) ?? null,
    corporation_identifier: identifiers.has(v.entryId),
    former_vids: (former.get(v.entryId) ?? []).map(rowFields) as Json[],
    ecosystem_ids: ecosystems.get(v.entryId) ?? [],
    roles: roles.get(v.entryId) ?? [],
    budget: budgets.get(v.entryId) ?? null,
    issued: counted.get(String(v.entryId))?.issued ?? 0,
    verified: counted.get(String(v.entryId))?.verified ?? 0,
    fee_allowance:
      v.fields.vs_account === ''
        ? null
        : (allowances.get(`${v.fields.corporation_id}/${String(v.fields.vs_account).toLowerCase()}`) ?? null),
  }))
}
