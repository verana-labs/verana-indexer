import type { Knex } from 'knex'
import { parseTimeNs } from '../../core/decode/time'
import { encodeInt64, encodeTimeNs } from '../../core/encode'
import { asChainProxy } from '../../core/proxy'
import { itemFields } from '../../core/store/entity_table'
import { type EntityDef, type Json } from '../../core/types'
import { SPONSORSHIP, SPONSORSHIP_TYPE } from '../../modules/de/entities'
import { slotKey, slotsPresent } from '../../modules/de/slots'
import {
  applyIdPage,
  atHeight,
  type Body,
  notFound,
  type RouteCtx,
  responseTimeNs,
  upToHeight,
  whereModifiedAfter,
} from '../framework'

type Row = Record<string, unknown>

const MARKER = ['deleted', 'deleted_at', 'deleted_height', 'swept_height', 'end_reason', 'deleted_tx_hash'] as const

const encode = (def: EntityDef, name: string, value: unknown): Json => {
  const field = itemFields(def).get(name)
  if (!field) throw new Error(`${def.type}: no field ${name}`)
  return value === null || value === undefined ? null : field.encode(value)
}

// The `elected` and `active` tests in SQL, over a sponsorship `v` joined to its sponsored corporation `c`
const ELECTED = 'COALESCE(c.sponsor_corporation_id = v.sponsor_corporation_id, false)'
const ACTIVE = `(${ELECTED} AND v.deleted = false AND (v.period IS NOT NULL OR v.expiration IS NULL OR v.expiration > ?::int8))`

// Sponsorship versions at the response block with the sponsored corporation as it was then
export function sponsorshipsAt(ctx: RouteCtx): Knex.QueryBuilder {
  const h = String(ctx.view.height)
  return atHeight(ctx.db('sponsorship_v as v'), ctx.view, {
    alias: 'v',
    current: true,
  }).leftJoin('corporation_v as c', (join) =>
    join
      .on('c.entry_id', 'v.sponsored_corporation_id')
      .andOn(ctx.db.raw('c.valid_from <= ?::int8', [h]))
      .andOn(ctx.db.raw('(c.valid_to IS NULL OR c.valid_to > ?::int8)', [h]))
  )
}

export const SPONSORSHIP_COLUMNS = [
  'v.*',
  'c.sponsor_corporation_id as elected_sponsor',
  'c.policy_address as sponsored_policy',
]

// A proxied time: the year 1 and nothing are no time
function proxiedTime(value: unknown): bigint | null {
  if (typeof value !== 'string' || value === '' || value.startsWith('0001-01-01')) return null
  try {
    return parseTimeNs(value)
  } catch {
    return null
  }
}

interface Node {
  remaining: Json
  expiration: bigint | null
}

// The sponsorship of the node at the response block; null when it does not answer in time
async function nodeOf(ctx: RouteCtx, r: Row): Promise<Node | null> {
  const proxy = asChainProxy(ctx.proxy)
  if (!proxy) return null
  const route = `/de/v1/sponsorship/get?sponsor_corporation_id=${r.sponsor_corporation_id}&sponsored_corporation_id=${r.sponsored_corporation_id}`
  const answer = await proxy.client.get<{ sponsorship?: Row }>(route, ctx.height, { deadline: ctx.deadline })
  const s = answer?.sponsorship
  if (!s) return null
  const remaining = Array.isArray(s.remaining_spend) ? s.remaining_spend : []
  return {
    remaining: remaining as Json,
    expiration: proxiedTime(s.expiration),
  }
}

const empty = (coins: Json): boolean => Array.isArray(coins) && coins.length === 0

// Sponsorship objects for stored rows, as of the response block
export async function renderSponsorships(ctx: RouteCtx, rows: Row[]): Promise<Json[]> {
  if (rows.length === 0) return []
  // the node answers while the queries run
  const live = rows.filter((r) => r.deleted === false)
  const nodes = new Map<string, Node | null>()
  const asked = Promise.all(live.map(async (r) => nodes.set(String(r.entry_id), await nodeOf(ctx, r))))
  const t = await responseTimeNs(ctx)

  const feeRows = live.filter((r) => r.covers_fees === true)
  const sponsors = new Map(
    (
      (await atHeight(ctx.db('corporation_v as s'), ctx.view, {
        alias: 's',
        current: true,
      })
        .whereIn('s.entry_id', [...new Set(feeRows.map((r) => String(r.sponsor_corporation_id)))])
        .select('s.entry_id', 's.policy_address')) as Row[]
    ).map((r) => [String(r.entry_id), String(r.policy_address)])
  )
  const pairs = feeRows.flatMap((r) => {
    const granter = sponsors.get(String(r.sponsor_corporation_id))
    return granter === undefined || r.sponsored_policy === null
      ? []
      : [{ granter, grantee: String(r.sponsored_policy) }]
  })
  const present = await slotsPresent(ctx.db, pairs, ctx.height)
  await ctx.release()
  await asked

  return rows.map((r) => {
    const isLive = r.deleted === false
    const period = r.period === null || r.period === undefined ? null : BigInt(r.period as string)
    const expiration = r.expiration === null || r.expiration === undefined ? null : BigInt(r.expiration as string)
    const spend = encode(SPONSORSHIP, 'spend_limit', r.spend_limit)
    const node = isLive ? (nodes.get(String(r.entry_id)) ?? null) : null
    const shown = period === null ? expiration : node === null ? null : node.expiration
    const remaining = node === null ? null : node.remaining
    let available: Json = null
    if (isLive && !empty(spend)) {
      if (period !== null && shown === null) available = null
      else if (period !== null && shown !== null && shown <= t) available = spend
      else available = remaining
    }
    const elected = r.elected_sponsor !== null && String(r.elected_sponsor) === String(r.sponsor_corporation_id)
    const granter = sponsors.get(String(r.sponsor_corporation_id))
    const allowance =
      r.covers_fees !== true
        ? null
        : isLive &&
          granter !== undefined &&
          r.sponsored_policy !== null &&
          present.has(slotKey(granter, String(r.sponsored_policy)))
    return {
      id: encodeInt64(String(r.entry_id)),
      sponsor_corporation_id: encode(SPONSORSHIP, 'sponsor_corporation_id', r.sponsor_corporation_id),
      sponsored_corporation_id: encode(SPONSORSHIP, 'sponsored_corporation_id', r.sponsored_corporation_id),
      msg_types: encode(SPONSORSHIP, 'msg_types', r.msg_types),
      spend_limit: spend,
      remaining_spend: remaining,
      expiration: shown === null ? null : encodeTimeNs(shown, 'sub'),
      period: encode(SPONSORSHIP, 'period', r.period),
      available_spend: available,
      covers_fees: r.covers_fees === true,
      fee_spend_limit: encode(SPONSORSHIP, 'fee_spend_limit', r.fee_spend_limit),
      created: encode(SPONSORSHIP, 'created', r.created),
      elected,
      active: elected && isLive && (period !== null || expiration === null || expiration > t),
      expired: period === null && expiration !== null && expiration <= t,
      fee_allowance_present: allowance,
      last_raised_at: encode(SPONSORSHIP, 'last_raised_at', r.last_raised_at),
      last_raised_height: encode(SPONSORSHIP, 'last_raised_height', r.last_raised_height),
      ...Object.fromEntries(MARKER.map((n) => [n, encode(SPONSORSHIP, n, r[n])])),
    }
  })
}

// The live sponsorship of the pair at the response block, else the latest deleted one; 404 when it never existed
export async function getSponsorship(ctx: RouteCtx): Promise<Body> {
  const p = ctx.params
  const row = await sponsorshipsAt(ctx)
    .where('v.sponsor_corporation_id', String(p.sponsor_corporation_id))
    .where('v.sponsored_corporation_id', String(p.sponsored_corporation_id))
    .orderBy('v.deleted', 'asc')
    .orderBy('v.entry_id', 'desc')
    .select(SPONSORSHIP_COLUMNS)
    .first()
  if (!row) {
    throw notFound(`no sponsorship (${p.sponsor_corporation_id}, ${p.sponsored_corporation_id}) at this block`)
  }
  return { sponsorship: (await renderSponsorships(ctx, [row as Row]))[0] }
}

// Sponsorships at the response block; the deleted ones only with `include_deleted`
export async function listSponsorships(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const p = ctx.params
  const t = await responseTimeNs(ctx)
  const q = sponsorshipsAt(ctx)
  if (p.sponsor_corporation_id !== undefined) q.where('v.sponsor_corporation_id', String(p.sponsor_corporation_id))
  if (p.sponsored_corporation_id !== undefined)
    q.where('v.sponsored_corporation_id', String(p.sponsored_corporation_id))
  if (p.covers_fees !== undefined) q.where('v.covers_fees', p.covers_fees as boolean)
  if (p.include_deleted !== true) q.where('v.deleted', false)
  if (p.elected !== undefined) q.whereRaw(p.elected === true ? ELECTED : `NOT ${ELECTED}`)
  if (p.active !== undefined) q.whereRaw(p.active === true ? ACTIVE : `NOT ${ACTIVE}`, [t.toString()])
  if (p.modified_after !== undefined) {
    q.whereExists(
      whereModifiedAfter(
        upToHeight(ctx.db('activity_items as a'), 'a.height', ctx.view)
          .where('a.entity_type', SPONSORSHIP_TYPE)
          .whereRaw(`a.entity_key = v.sponsor_corporation_id::text || '/' || v.sponsored_corporation_id::text`),
        'a.time_ns',
        p.modified_after as bigint
      ).select(ctx.db.raw('1'))
    )
  }
  const rows = (await applyIdPage(q.select(SPONSORSHIP_COLUMNS), ctx.page, 'v.entry_id')) as Row[]
  return { sponsorships: await renderSponsorships(ctx, rows) }
}
