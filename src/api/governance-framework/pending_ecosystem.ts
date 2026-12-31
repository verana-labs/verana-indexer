import { encodeInt64 } from '../../core/encode'
import { storedNs, timeText } from '../../modules/_values'
import { inGrace } from '../../modules/gf/check_acceptance'
import { applyIdPage, type Body, badRequest, type RouteCtx, responseTimeNs } from '../framework'
import { inForce, partiesOfEcosystems } from '../participants/live'
import { versionsOf } from './view'

type Row = Record<string, unknown>

// GF-QRY-4 `pending` for ECOSYSTEM: the parties of the ecosystem, the controller left out, whose accepted version is
// not the one in force; a party that accepted nothing has `version` null
export async function pendingEcosystemRows(ctx: RouteCtx): Promise<Body[]> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const p = ctx.params
  if (p.ecosystem_id === undefined) throw badRequest('pending needs ecosystem_id')
  if (p.history === true || p.version !== undefined)
    throw badRequest('pending cannot be combined with history or version')
  const ecosystem = String(p.ecosystem_id)
  const owner = await versionsOf(ctx, 'ecosystem_v', 'e')
    .where('e.entry_id', ecosystem)
    .first('e.active_version', 'e.acceptance_deadline')
  if (!owner) return []
  const inForceVersion = Number(owner.active_version)
  const parties = partiesOfEcosystems(ctx.view, [ecosystem])
  const accepted = inForce(ctx.view, 'a')
  const q = ctx.db
    .select('p.corporation_id', 'a.version', 'a.accepted')
    .from(ctx.db.raw(`(${parties.text}) p`, parties.bindings))
    .joinRaw(
      `LEFT JOIN ecosystem_acceptance_v a ON a.ecosystem_id = ? AND a.corporation_id = p.corporation_id AND ${accepted.text}`,
      [ecosystem, ...accepted.bindings]
    )
    .whereRaw('(a.version IS NULL OR a.version <> ?)', [inForceVersion])
  if (p.corporation_id !== undefined) q.where('p.corporation_id', String(p.corporation_id))
  const rows = (await applyIdPage(q, ctx.page, 'p.corporation_id')) as Row[]
  const deadline = storedNs(owner.acceptance_deadline)
  const now = await responseTimeNs(ctx)
  return rows.map((r) => ({
    id: encodeInt64(r.corporation_id as string),
    kind: 'ECOSYSTEM',
    ecosystem_id: encodeInt64(ecosystem),
    corporation_id: encodeInt64(r.corporation_id as string),
    delegate: null,
    version: r.version === null ? null : Number(r.version),
    accepted: timeText(r.accepted),
    version_in_force: inForceVersion,
    current: false,
    in_grace: r.version !== null && inGrace(true, deadline, now),
    height: null,
    tx_hash: null,
    activity_id: null,
  }))
}
