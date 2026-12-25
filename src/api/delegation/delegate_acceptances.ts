import { encodeInt64 } from '../../core/encode'
import { storedNs, timeText } from '../../modules/_values'
import { inGrace } from '../../modules/gf/check_acceptance'
import {
  applyIdPage,
  type Body,
  badRequest,
  parseTimestamp,
  type RouteCtx,
  responseTimeNs,
  upToHeight,
} from '../framework'
import { delegatesAt, type Row } from './delegate_view'

const ENTITY = 'DELEGATE_AUTHORIZATION'
const ACCEPT_EVENT = 'accept_corporation_governance_framework'

const keyOf = (r: Row): string => `${r.corporation_id}/${r.delegate}`

// An event time kept in an item: RFC 3339 text, whole seconds
function itemTime(v: unknown): string | null {
  if (typeof v !== 'string') return null
  try {
    return timeText(parseTimestamp(v))
  } catch {
    return null
  }
}

// The `now` of the latest acceptance of each entry since the entry was last revoked or removed; null when none
async function acceptedAt(ctx: RouteCtx, keys: string[]): Promise<Map<string, string | null>> {
  const out = new Map<string, string | null>()
  if (keys.length === 0) return out
  const items = (): ReturnType<typeof upToHeight> =>
    upToHeight(ctx.db('activity_items'), 'height', ctx.view).where('entity_type', ENTITY).whereIn('entity_key', keys)
  const accepts = (await items()
    .where('event_type', ACCEPT_EVENT)
    .orderBy([{ column: 'entity_key' }, { column: 'id', order: 'desc' }])
    .distinctOn('entity_key')
    .select('id', 'entity_key', ctx.db.raw("attributes->>'now' as now"))) as Row[]
  const ends = (await items()
    .whereRaw("changes->>'deleted' = 'true'")
    .groupBy('entity_key')
    .select('entity_key')
    .max('id as id')) as Row[]
  const endId = new Map(ends.map((r) => [String(r.entity_key), BigInt(r.id as string)]))
  for (const r of accepts) {
    const key = String(r.entity_key)
    const gone = endId.get(key)
    out.set(key, gone !== undefined && gone > BigInt(r.id as string) ? null : itemTime(r.now))
  }
  return out
}

// One row per live entry; `pending` keeps those whose accepted version is not the corporation's active version
export async function currentRows(ctx: RouteCtx, pending: boolean): Promise<Body[]> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const p = ctx.params
  const q = delegatesAt(ctx)
    .join('corporation_v as c', (j) =>
      j
        .on('c.entry_id', 'v.corporation_id')
        .andOn(ctx.db.raw('c.valid_from <= ?', [ctx.height]))
        .andOn(ctx.db.raw('(c.valid_to IS NULL OR c.valid_to > ?)', [ctx.height]))
    )
    .where('v.deleted', false)
  if (p.corporation_id !== undefined) q.where('v.corporation_id', p.corporation_id.toString())
  if (p.delegate !== undefined) q.where('v.delegate', p.delegate.text)
  if (p.version !== undefined) {
    if (p.version > BigInt(2) ** BigInt(31) - BigInt(1)) q.whereRaw('false')
    else q.where('v.accepted_cgf_version', Number(p.version))
  }
  if (pending) q.whereRaw('v.accepted_cgf_version <> c.active_version')
  const rows = (await applyIdPage(
    q.select(
      'v.entry_id',
      'v.corporation_id',
      'v.delegate',
      'v.accepted_cgf_version',
      'c.active_version',
      'c.acceptance_deadline'
    ),
    ctx.page,
    'v.entry_id'
  )) as Row[]
  if (rows.length === 0) return []
  const nowNs = await responseTimeNs(ctx)
  const accepted = await acceptedAt(ctx, rows.map(keyOf))
  return rows.map((r) => {
    const version = Number(r.accepted_cgf_version)
    const current = version === Number(r.active_version)
    return {
      id: encodeInt64(r.entry_id as string),
      kind: 'CORPORATION',
      ecosystem_id: null,
      corporation_id: encodeInt64(r.corporation_id as string),
      delegate: r.delegate as string,
      version: version === 0 ? null : version,
      accepted: version === 0 ? null : (accepted.get(keyOf(r)) ?? null),
      version_in_force: Number(r.active_version),
      current,
      in_grace: inGrace(!current && version !== 0, storedNs(r.acceptance_deadline), nowNs),
      height: null,
      tx_hash: null,
      activity_id: null,
    }
  })
}

// One row per acceptance event and per genesis row that holds a version
export async function historyRows(ctx: RouteCtx): Promise<Body[]> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const p = ctx.params
  const q = upToHeight(ctx.db('activity_items'), 'height', ctx.view)
    .where('entity_type', ENTITY)
    .where((b) =>
      b
        .where((a) => a.where('event_type', ACCEPT_EVENT).where('origin', '<>', 'GENESIS'))
        .orWhere((g) =>
          g.where('origin', 'GENESIS').whereRaw("jsonb_typeof(changes->'accepted_cgf_version') = 'number'")
        )
    )
  if (p.corporation_id !== undefined && p.delegate !== undefined)
    q.where('entity_key', `${p.corporation_id}/${p.delegate.text}`)
  else if (p.corporation_id !== undefined) q.whereRaw("split_part(entity_key, '/', 1) = ?", [String(p.corporation_id)])
  else if (p.delegate !== undefined) q.whereRaw("split_part(entity_key, '/', 2) = ?", [p.delegate.text])
  if (p.version !== undefined) q.whereRaw("changes->>'accepted_cgf_version' = ?", [String(p.version)])
  const items = (await applyIdPage(
    q.select('id', 'origin', 'height', 'tx_hash', 'entity_key', 'changes', 'attributes'),
    ctx.page,
    'id'
  )) as Row[]
  return items.map((i) => {
    const [corporation, delegate] = String(i.entity_key).split('/')
    const genesis = i.origin === 'GENESIS'
    return {
      id: encodeInt64(i.id as string),
      kind: 'CORPORATION',
      ecosystem_id: null,
      corporation_id: encodeInt64(corporation),
      delegate,
      version: Number((i.changes as Row).accepted_cgf_version),
      accepted: genesis ? null : itemTime((i.attributes as Row).now),
      version_in_force: null,
      current: null,
      in_grace: null,
      height: encodeInt64(i.height as string),
      tx_hash: i.tx_hash === null ? null : String(i.tx_hash).toUpperCase(),
      activity_id: encodeInt64(i.id as string),
    }
  })
}

// Acceptances of kind CORPORATION
export async function listDelegateAcceptances(ctx: RouteCtx): Promise<Body> {
  const p = ctx.params
  if (p.corporation_id === undefined && p.delegate === undefined)
    throw badRequest('kind CORPORATION needs corporation_id or delegate')
  if (p.pending === true) {
    if (p.corporation_id === undefined) throw badRequest('parameter pending needs corporation_id')
    if (p.history === true || p.version !== undefined)
      throw badRequest('parameter pending cannot be combined with history or version')
  }
  if (p.history === true) return { acceptances: await historyRows(ctx) }
  return { acceptances: await currentRows(ctx, p.pending === true) }
}
