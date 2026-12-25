import type { Knex } from 'knex'
import { encodeInt64 } from '../../core/encode'
import { storedNs, timeText } from '../../modules/_values'
import { inGrace, ngfPending } from '../../modules/gf/check_acceptance'
import { listDelegateAcceptances } from '../delegation/delegate_acceptances'
import {
  applyIdPage,
  type Body,
  badRequest,
  parseTimestamp,
  type RouteCtx,
  responseTimeNs,
  upToHeight,
} from '../framework'
import { networkAt } from './network'
import { pendingEcosystemRows } from './pending_ecosystem'
import { versionsOf } from './view'

type Row = Record<string, unknown>

export const KINDS = ['ECOSYSTEM', 'NETWORK', 'CORPORATION'] as const

const INT32_MAX = 2n ** 31n - 1n

// Versions are int4 columns: a larger value matches nothing
const versionIs = (q: Knex.QueryBuilder, column: string, v: bigint): void =>
  void (v > INT32_MAX ? q.whereRaw('false') : q.where(column, Number(v)))

// An event time kept in an item: RFC 3339 text, whole seconds
function itemTime(v: unknown): string | null {
  if (typeof v !== 'string') return null
  try {
    return timeText(parseTimestamp(v))
  } catch {
    return null
  }
}

// What a row has beyond the acceptance itself, null where it does not apply
const NO_ITEM = { height: null, tx_hash: null, activity_id: null }
const NO_STATE = { version_in_force: null, current: null, in_grace: null }

async function ecosystemRows(ctx: RouteCtx): Promise<Body[]> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const p = ctx.params
  const q = versionsOf(ctx, 'ecosystem_acceptance_v', 'a')
  if (p.ecosystem_id !== undefined) q.where('a.ecosystem_id', String(p.ecosystem_id))
  if (p.corporation_id !== undefined) q.where('a.corporation_id', String(p.corporation_id))
  if (p.version !== undefined) versionIs(q, 'a.version', p.version as bigint)
  const rows = (await applyIdPage(
    q.select('a.entry_id', 'a.ecosystem_id', 'a.corporation_id', 'a.version', 'a.accepted'),
    ctx.page,
    'a.entry_id'
  )) as Row[]
  if (rows.length === 0) return []
  const owners = new Map(
    (
      (await versionsOf(ctx, 'ecosystem_v', 'e')
        .whereIn('e.entry_id', [...new Set(rows.map((r) => String(r.ecosystem_id)))])
        .select('e.entry_id', 'e.active_version', 'e.acceptance_deadline')) as Row[]
    ).map((r) => [String(r.entry_id), r])
  )
  const now = await responseTimeNs(ctx)
  return rows.map((r) => {
    const owner = owners.get(String(r.ecosystem_id))
    const inForce = owner ? Number(owner.active_version) : null
    const current = inForce === null ? null : Number(r.version) === inForce
    const deadline = storedNs(owner?.acceptance_deadline)
    return {
      id: encodeInt64(r.entry_id as string),
      kind: 'ECOSYSTEM',
      ecosystem_id: encodeInt64(r.ecosystem_id as string),
      corporation_id: encodeInt64(r.corporation_id as string),
      delegate: null,
      version: Number(r.version),
      accepted: timeText(r.accepted),
      version_in_force: inForce,
      current,
      in_grace: current === null ? null : inGrace(!current, deadline, now),
      ...NO_ITEM,
    }
  })
}

// The `now` of the latest acceptance event of each corporation; null when no event touched it
async function acceptedAt(ctx: RouteCtx, corporationIds: string[]): Promise<Map<string, string | null>> {
  const out = new Map<string, string | null>()
  if (corporationIds.length === 0) return out
  const rows = (await upToHeight(ctx.db('activity_items'), 'height', ctx.view)
    .where('entity_type', 'CORPORATION')
    .whereIn('entity_key', corporationIds)
    .whereRaw("changes \\? 'accepted_ngf_version'")
    .where('origin', '<>', 'GENESIS')
    .orderBy([{ column: 'entity_key' }, { column: 'id', order: 'desc' }])
    .distinctOn('entity_key')
    .select('entity_key', ctx.db.raw("attributes->>'now' as now"))) as Row[]
  for (const r of rows) out.set(String(r.entity_key), itemTime(r.now))
  return out
}

// One row per corporation; `pending` keeps those whose accepted version is not the one in force
async function networkRows(ctx: RouteCtx, pending: boolean): Promise<Body[]> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const p = ctx.params
  const network = await networkAt(ctx)
  const inForce = network.inForce?.version ?? null
  const q = versionsOf(ctx, 'corporation_v', 'c')
  if (p.corporation_id !== undefined) q.where('c.entry_id', String(p.corporation_id))
  if (p.version !== undefined) versionIs(q, 'c.accepted_ngf_version', p.version as bigint)
  // with no version in force every corporation is pending
  if (pending && inForce !== null) q.where('c.accepted_ngf_version', '<>', inForce)
  const rows = (await applyIdPage(q.select('c.entry_id', 'c.accepted_ngf_version'), ctx.page, 'c.entry_id')) as Row[]
  if (rows.length === 0) return []
  const now = await responseTimeNs(ctx)
  const accepted = await acceptedAt(
    ctx,
    rows.map((r) => String(r.entry_id))
  )
  return rows.map((r) => {
    const behind = ngfPending(Number(r.accepted_ngf_version), network.inForce)
    return {
      id: encodeInt64(r.entry_id as string),
      kind: 'NETWORK',
      ecosystem_id: null,
      corporation_id: encodeInt64(r.entry_id as string),
      delegate: null,
      version: Number(r.accepted_ngf_version),
      accepted: accepted.get(String(r.entry_id)) ?? null,
      version_in_force: inForce,
      current: !behind,
      in_grace: inGrace(behind, network.deadline, now),
      ...NO_ITEM,
    }
  })
}

// The accepted version an item names; the migration indexes this expression
const ITEM_VERSION = "COALESCE(changes->>'version', attributes->>'version')"

const ITEM_COLUMNS = ['id', 'origin', 'height', 'tx_hash', 'entity_key', 'changes', 'attributes'] as const

async function historyRows(ctx: RouteCtx): Promise<Body[]> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const p = ctx.params
  const q = upToHeight(ctx.db('activity_items'), 'height', ctx.view)
  const ecosystem = p.kind === 'ECOSYSTEM'
  if (ecosystem) {
    q.where('entity_type', 'ECOSYSTEM_ACCEPTANCE')
    if (p.ecosystem_id !== undefined && p.corporation_id !== undefined) {
      q.where('entity_key', `${p.ecosystem_id}/${p.corporation_id}`)
    } else {
      if (p.ecosystem_id !== undefined) q.whereRaw("split_part(entity_key, '/', 1) = ?", [String(p.ecosystem_id)])
      if (p.corporation_id !== undefined) q.whereRaw("split_part(entity_key, '/', 2) = ?", [String(p.corporation_id)])
    }
    if (p.version !== undefined) q.whereRaw(`${ITEM_VERSION} = ?`, [String(p.version)])
  } else {
    q.where('entity_type', 'CORPORATION').whereRaw("changes \\? 'accepted_ngf_version'")
    if (p.corporation_id !== undefined) q.where('entity_key', String(p.corporation_id))
    if (p.version !== undefined) q.whereRaw("changes->>'accepted_ngf_version' = ?", [String(p.version)])
  }
  const items = (await applyIdPage(q.select(...ITEM_COLUMNS), ctx.page, 'id')) as Row[]
  const rows: Body[] = []
  for (const i of items) {
    const changes = (i.changes ?? {}) as Row
    const attributes = (i.attributes ?? {}) as Row
    const genesis = i.origin === 'GENESIS'
    const [ecosystemId, corporationId] = String(i.entity_key).split('/')
    let version: unknown
    let accepted: string | null
    if (ecosystem) {
      version = changes.version ?? attributes.version
      accepted = itemTime(genesis ? changes.accepted : (attributes.now ?? changes.accepted))
    } else {
      version = changes.accepted_ngf_version
      accepted = genesis ? null : itemTime(attributes.now)
    }
    rows.push({
      id: encodeInt64(i.id as string),
      kind: p.kind,
      ecosystem_id: ecosystem ? encodeInt64(ecosystemId) : null,
      corporation_id: encodeInt64(ecosystem ? corporationId : String(i.entity_key)),
      delegate: null,
      version: version === null || version === undefined ? null : Number(version),
      accepted,
      ...NO_STATE,
      height: encodeInt64(i.height as string),
      tx_hash: i.tx_hash === null ? null : String(i.tx_hash).toUpperCase(),
      activity_id: encodeInt64(i.id as string),
    })
  }
  return rows
}

// The kinds a filter belongs to; a filter not listed here applies to every kind
const FILTER_KINDS: Record<string, readonly string[]> = {
  ecosystem_id: ['ECOSYSTEM'],
  delegate: ['CORPORATION'],
}

// Acceptances of a kind: the current state, or with `history` one row per acceptance event
export async function listAcceptances(ctx: RouteCtx): Promise<Body> {
  const p = ctx.params
  for (const [name, kinds] of Object.entries(FILTER_KINDS))
    if (p[name] !== undefined && !kinds.includes(p.kind as string))
      throw badRequest(`parameter ${name} does not apply to kind ${p.kind}`)
  if (p.kind === 'CORPORATION') return listDelegateAcceptances(ctx)
  if (p.pending === true && (p.history === true || p.version !== undefined))
    throw badRequest('parameter pending cannot be combined with history or version')
  if (p.kind === 'ECOSYSTEM' && p.pending === true) return { acceptances: await pendingEcosystemRows(ctx) }
  if (p.kind === 'ECOSYSTEM' && p.ecosystem_id === undefined && p.corporation_id === undefined)
    throw badRequest('kind ECOSYSTEM needs ecosystem_id or corporation_id')
  if (p.history === true) return { acceptances: await historyRows(ctx) }
  return { acceptances: p.kind === 'ECOSYSTEM' ? await ecosystemRows(ctx) : await networkRows(ctx, p.pending === true) }
}
