import type { Knex } from 'knex'
import { parseTimeNs } from '../../core/decode/time'
import { encodeCoins, encodeInt64, encodeTimeNs } from '../../core/encode'
import { asChainProxy } from '../../core/proxy'
import { columnOf, itemFields, persistedFields } from '../../core/store/entity_table'
import { fromDb } from '../../core/store/values'
import type { Coin, Fields, Json } from '../../core/types'
import { DELEGATE_AUTHORIZATION } from '../../modules/de/entities'
import { atHeight, type Body, type RouteCtx, responseTimeNs } from '../framework'

export type Row = Record<string, unknown>

// What the node holds of a delegate authorization at the response block
interface NodeBalance {
  remaining: Coin[]
  expiration: bigint | null
}

const encoded = (name: string, value: unknown): Json => {
  const field = itemFields(DELEGATE_AUTHORIZATION).get(name)
  if (!field) throw new Error(`DELEGATE_AUTHORIZATION: no field ${name}`)
  return value === null || value === undefined ? null : field.encode(value)
}

export function fieldsOf(row: Row): Fields {
  const fields: Fields = {}
  for (const f of persistedFields(DELEGATE_AUTHORIZATION)) fields[f.name] = fromDb(f.sql, row[columnOf(f)])
  return fields
}

export const delegatesAt = (ctx: RouteCtx): Knex.QueryBuilder =>
  atHeight(ctx.db('delegate_authorization_v as v'), ctx.view, { alias: 'v', current: true })

// The node's `/de/v1/authz/get`; null when it does not answer or holds no such entry
async function balanceOf(ctx: RouteCtx, corporation: string, delegate: string): Promise<NodeBalance | null> {
  const proxy = asChainProxy(ctx.proxy)
  if (!proxy) return null
  const answer = await proxy.client.get<{
    delegate_authorization?: { remaining_spend?: Coin[]; expiration?: string }
  }>(`/de/v1/authz/get?corporation_id=${corporation}&delegate=${delegate}`, ctx.height, { deadline: ctx.deadline })
  const held = answer?.delegate_authorization
  if (!held) return null
  return {
    remaining: held.remaining_spend ?? [],
    expiration: held.expiration ? parseTimeNs(held.expiration) : null,
  }
}

// Spend limit while a finished cycle waits for its reset, else what the node holds; null without a limit or a value
function availableSpend(
  spend: Coin[],
  period: bigint | null,
  remaining: Coin[] | null,
  expiration: bigint | null,
  nowNs: bigint
): Coin[] | null {
  if (spend.length === 0) return null
  if (period !== null) {
    if (expiration === null) return null
    if (expiration <= nowNs) return spend
  }
  return remaining
}

interface Subject {
  active: number
  deadline: bigint | null
}

async function subjectsOf(ctx: RouteCtx, ids: string[]): Promise<Map<string, Subject>> {
  const rows = (await atHeight(ctx.db('corporation_v as c'), ctx.view, { alias: 'c', current: true })
    .whereIn('c.entry_id', ids)
    .select('c.entry_id', 'c.active_version', 'c.acceptance_deadline')) as Row[]
  return new Map(
    rows.map((r) => [
      String(r.entry_id),
      {
        active: Number(r.active_version),
        deadline: r.acceptance_deadline === null ? null : BigInt(r.acceptance_deadline as string),
      },
    ])
  )
}

// Keys (corporation|delegate) that hold a live DELEGATE fee grant at the response block
async function feeGrantKeys(ctx: RouteCtx, rows: Row[]): Promise<Set<string>> {
  const pairs = rows.map((r) => [String(r.corporation_id), String(r.delegate)])
  if (pairs.length === 0) return new Set()
  const found = (await atHeight(ctx.db('fee_grant_v as f'), ctx.view, { alias: 'f', current: true })
    .where('f.deleted', false)
    .where('f.kind', 'DELEGATE')
    .whereIn(['f.grantor_corporation_id', 'f.grantee'], pairs)
    .select('f.grantor_corporation_id', 'f.grantee')) as Row[]
  return new Set(found.map((r) => `${r.grantor_corporation_id}|${r.grantee}`))
}

const MARKER = ['deleted', 'deleted_at', 'deleted_height', 'swept_height', 'end_reason', 'deleted_tx_hash'] as const

// DelegateAuthorization objects of stored rows at the response block, in the order of `rows`
export async function renderDelegates(ctx: RouteCtx, rows: Row[]): Promise<Body[]> {
  if (rows.length === 0) return []
  // the node answers while the queries run
  const balances = new Map<string, NodeBalance | null>()
  const asked = Promise.all(
    rows
      .filter((r) => r.deleted !== true)
      .map(async (r) =>
        balances.set(String(r.entry_id), await balanceOf(ctx, String(r.corporation_id), String(r.delegate)))
      )
  )
  const nowNs = await responseTimeNs(ctx)
  const subjects = await subjectsOf(ctx, [...new Set(rows.map((r) => String(r.corporation_id)))])
  const grants = await feeGrantKeys(ctx, rows)
  await ctx.release()
  await asked

  return rows.map((row) => {
    const f = fieldsOf(row)
    const live = f.deleted !== true
    const period = f.period === null ? null : (f.period as bigint)
    const stored = f.expiration === null ? null : (f.expiration as bigint)
    const spend = (f.spend_limit as Coin[]) ?? []
    const node = balances.get(String(row.entry_id)) ?? null
    const remaining = live && node ? node.remaining : null
    // with a period the node moves the end of the cycle
    const expiration = period === null ? stored : live && node ? node.expiration : null
    const accepted = Number(f.accepted_cgf_version)
    const subject = subjects.get(String(f.corporation_id))
    const inGrace = accepted !== 0 && subject?.deadline != null && nowNs < subject.deadline
    const usable = subject !== undefined && accepted === subject.active
    const expired = period === null && stored !== null && stored <= nowNs
    let status: string | null = null
    if (live) status = expired ? 'EXPIRED' : usable ? 'USABLE' : inGrace ? 'ACCEPTANCE_DUE' : 'ACCEPTANCE_REQUIRED'
    const body: Body = {
      id: encodeInt64(row.entry_id as string),
      corporation_id: encoded('corporation_id', f.corporation_id),
      delegate: f.delegate as string,
      msg_types: f.msg_types as string[],
      spend_limit: encodeCoins(spend),
      remaining_spend: remaining,
      expiration: expiration === null ? null : encodeTimeNs(expiration, 'sub'),
      period: encoded('period', period),
      available_spend: live ? availableSpend(spend, period, remaining, expiration, nowNs) : null,
      accepted_cgf_version: encoded('accepted_cgf_version', accepted),
      cgf_accepted: usable || inGrace,
      delegate_status: status,
      fee_grant: grants.has(`${f.corporation_id}|${f.delegate}`),
      expired,
      granted_at: encoded('granted_at', f.granted_at),
      granted_height: encoded('granted_height', f.granted_height),
    }
    for (const name of MARKER) body[name] = encoded(name, f[name])
    return body
  })
}
