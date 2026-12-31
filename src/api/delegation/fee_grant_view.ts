import type { Knex } from 'knex'
import { asChainProxy } from '../../core/proxy'
import { itemFields } from '../../core/store/entity_table'
import type { Json } from '../../core/types'
import { FEE_GRANT } from '../../modules/de/entities'
import { slotKey, slotsPresent } from '../../modules/de/slots'
import { atHeight, type Body, type RouteCtx, responseTimeNs } from '../framework'
import { availableFeeSpend } from './fee_allowance'

type Row = Record<string, unknown>

const FIELDS = [
  'kind',
  'grantor_corporation_id',
  'grantee',
  'msg_types',
  'allowed_msg_type_urls',
  'spend_limit',
  'expiration',
  'period',
  'granted_at',
  'granted_height',
  'deleted',
  'deleted_at',
  'deleted_height',
  'swept_height',
  'end_reason',
  'deleted_tx_hash',
]

const encode = (name: string, value: unknown): Json => {
  const field = itemFields(FEE_GRANT).get(name)
  if (!field) throw new Error(`FEE_GRANT has no field ${name}`)
  return value === null || value === undefined ? null : field.encode(value)
}

const at = (ctx: RouteCtx, table: string, alias: string): Knex.QueryBuilder =>
  atHeight(ctx.db(`${table} as ${alias}`), ctx.view, { alias, current: true })

// `policy_address` of each corporation at the response block
async function policiesOf(ctx: RouteCtx, ids: string[]): Promise<Map<string, string>> {
  if (ids.length === 0) return new Map()
  const rows = (await at(ctx, 'corporation_v', 'c')
    .whereIn('c.entry_id', ids)
    .select('c.entry_id', 'c.policy_address')) as Row[]
  return new Map(rows.map((r) => [String(r.entry_id), String(r.policy_address)]))
}

// Corporation whose `policy_address` is each account, at the response block
async function corporationsOf(ctx: RouteCtx, accounts: string[]): Promise<Map<string, string>> {
  if (accounts.length === 0) return new Map()
  const rows = (await at(ctx, 'corporation_v', 'c')
    .whereRaw('c.policy_address = any(?)', [accounts])
    .select('c.entry_id', 'c.policy_address')) as Row[]
  return new Map(rows.map((r) => [String(r.policy_address), String(r.entry_id)]))
}

// Where an ended grant read its entries: the last block it was live
const lastLive = (r: Row): bigint | null =>
  r.deleted === true && r.deleted_height !== null && r.deleted_height !== undefined
    ? BigInt(r.deleted_height as string) - BigInt(1)
    : null

const keyOf = (r: Row, height?: bigint): string =>
  `${String(r.grantor_corporation_id)}/${String(r.grantee)}${height === undefined ? '' : `@${height}`}`

// Entries of each (corporation, vs_account) with a fee_spend_limit, ascending, keyed `<corporation>/<account>`;
// an ended grant is read at its last live block, keyed `<corporation>/<account>@<block>`
async function vsIdsOf(ctx: RouteCtx, rows: Row[]): Promise<Map<string, string[]>> {
  const out = new Map<string, string[]>()
  const add = (key: string, id: unknown): void => void out.set(key, [...(out.get(key) ?? []), String(id)])
  const current = rows.filter((r) => lastLive(r) === null)
  const owners = [...new Set(current.map((r) => String(r.grantor_corporation_id)))]
  const accounts = [...new Set(current.map((r) => String(r.grantee)))]
  if (owners.length > 0) {
    const found = (await at(ctx, 'verifiable_service_v', 's')
      .whereIn('s.corporation_id', owners)
      .whereRaw('s.vs_account = any(?)', [accounts])
      .whereRaw('jsonb_array_length(s.fee_spend_limit) > 0')
      .orderBy('s.entry_id')
      .select('s.entry_id', 's.corporation_id', 's.vs_account')) as Row[]
    for (const r of found) add(`${String(r.corporation_id)}/${String(r.vs_account)}`, r.entry_id)
  }
  const ended = [
    ...new Map(
      rows.flatMap((r) => {
        const height = lastLive(r)
        return height === null ? [] : [[keyOf(r, height), { r, height }] as const]
      })
    ).values(),
  ]
  if (ended.length > 0) {
    const values = ended.map(() => '(?::int8, ?::text, ?::int8)').join(', ')
    const { rows: found } = (await ctx.db.raw(
      `SELECT x.corporation_id AS owner, x.vs_account AS account, x.h, s.entry_id
       FROM (VALUES ${values}) AS x(corporation_id, vs_account, h)
       JOIN verifiable_service_v s ON s.corporation_id = x.corporation_id AND s.vs_account = x.vs_account
         AND s.valid_from <= x.h AND (s.valid_to IS NULL OR s.valid_to > x.h)
         AND jsonb_array_length(s.fee_spend_limit) > 0
       ORDER BY s.entry_id`,
      ended.flatMap(({ r, height }) => [String(r.grantor_corporation_id), String(r.grantee), String(height)])
    )) as { rows: Row[] }
    for (const r of found) add(`${String(r.owner)}/${String(r.account)}@${String(r.h)}`, r.entry_id)
  }
  return out
}

// The x/feegrant Grant of the slot at the response block; null when the node does not answer
async function grantOf(ctx: RouteCtx, granter: string, grantee: string): Promise<Json> {
  const proxy = asChainProxy(ctx.proxy)
  if (!proxy) return null
  const answer = await proxy.client.get<{ allowance?: Json }>(
    `/cosmos/feegrant/v1beta1/allowance/${granter}/${grantee}`,
    ctx.height,
    { deadline: ctx.deadline }
  )
  return answer?.allowance ?? null
}

const timeOf = (v: unknown): bigint | null => (v === null || v === undefined ? null : BigInt(v as string))

// FeeGrant objects for rows of `fee_grant_v`, derived fields read in a few queries for the page
export async function renderFeeGrants(ctx: RouteCtx, rows: Row[], release = false): Promise<Body[]> {
  if (rows.length === 0) return []
  const now = await responseTimeNs(ctx)
  const policies = await policiesOf(ctx, [...new Set(rows.map((r) => String(r.grantor_corporation_id)))])
  const sponsored = await corporationsOf(
    ctx,
    rows.filter((r) => r.kind === 'SPONSORSHIP').map((r) => String(r.grantee))
  )
  const vsIds = await vsIdsOf(
    ctx,
    rows.filter((r) => r.kind === 'VS_ACCOUNT')
  )
  const granterOf = (r: Row): string => policies.get(String(r.grantor_corporation_id)) ?? ''
  const live = rows.filter((r) => r.deleted !== true && granterOf(r) !== '')
  const present = await slotsPresent(
    ctx.db,
    live.map((r) => ({ granter: granterOf(r), grantee: String(r.grantee) })),
    ctx.height
  )
  const isPresent = (r: Row): boolean => r.deleted !== true && present.has(slotKey(granterOf(r), String(r.grantee)))
  if (release) await ctx.release()
  const grants = new Map<Row, Json>()
  await Promise.all(
    rows.filter(isPresent).map(async (r) => grants.set(r, await grantOf(ctx, granterOf(r), String(r.grantee))))
  )
  return rows.map((r) => {
    const expiration = timeOf(r.expiration)
    const grant = grants.get(r) ?? null
    const base = Object.fromEntries(FIELDS.map((name) => [name, encode(name, r[name])]))
    return {
      id: String(r.entry_id),
      kind: base.kind,
      grantor_corporation_id: base.grantor_corporation_id,
      grantee: base.grantee,
      granter: granterOf(r),
      msg_types: base.msg_types,
      allowed_msg_type_urls: r.kind === 'SPONSORSHIP' ? base.allowed_msg_type_urls : null,
      spend_limit: base.spend_limit,
      expiration: base.expiration,
      period: base.period,
      vs_ids: r.kind === 'VS_ACCOUNT' ? (vsIds.get(keyOf(r, lastLive(r) ?? undefined)) ?? []) : [],
      sponsored_corporation_id: r.kind === 'SPONSORSHIP' ? (sponsored.get(String(r.grantee)) ?? null) : null,
      allowance_present: isPresent(r),
      allowance: grant,
      available_fee_spend: isPresent(r) && grant !== null ? availableFeeSpend(grant, now) : null,
      expired: r.period === null && expiration !== null && expiration <= now,
      granted_at: base.granted_at,
      granted_height: base.granted_height,
      deleted: base.deleted,
      deleted_at: base.deleted_at,
      deleted_height: base.deleted_height,
      swept_height: base.swept_height,
      end_reason: base.end_reason,
      deleted_tx_hash: base.deleted_tx_hash,
    }
  })
}
