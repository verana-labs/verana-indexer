import { encodeInt64, encodeTimeNs } from '../../core/encode'
import { toNs } from '../../core/types'
import { type Body, notFound, type RouteCtx, responseTimeNs } from '../framework'
import { versionsOf } from './view'

// The acceptance objects of corporations for an ecosystem at the response block, by corporation id; a corporation with
// none, or an ecosystem that does not exist, has no entry
export async function acceptancesOf(
  ctx: RouteCtx,
  ecosystem: string,
  corporations: string[]
): Promise<Map<string, Body>> {
  const out = new Map<string, Body>()
  if (corporations.length === 0) return out
  const owner = await versionsOf(ctx, 'ecosystem_v', 'e')
    .where('e.entry_id', ecosystem)
    .first('e.active_version', 'e.acceptance_deadline')
  if (!owner) return out
  const rows = await versionsOf(ctx, 'ecosystem_acceptance_v', 'a')
    .where('a.ecosystem_id', ecosystem)
    .whereIn('a.corporation_id', corporations)
    .select('a.corporation_id', 'a.version', 'a.accepted')
  const inForce = Number(owner.active_version)
  const deadline = owner.acceptance_deadline === null ? null : toNs(owner.acceptance_deadline)
  const now = await responseTimeNs(ctx)
  for (const row of rows) {
    const current = Number(row.version) === inForce
    out.set(String(row.corporation_id), {
      ecosystem_id: encodeInt64(ecosystem),
      corporation_id: encodeInt64(String(row.corporation_id)),
      version: Number(row.version),
      accepted: encodeTimeNs(toNs(row.accepted), 'seconds'),
      version_in_force: inForce,
      current,
      in_grace: !current && deadline !== null && now < deadline,
    })
  }
  return out
}

// The acceptance of a corporation for an ecosystem, 404 when it has none at the response block
export async function getAcceptance(ctx: RouteCtx): Promise<Body> {
  const { ecosystem_id: ecosystem, corporation_id: corporation } = ctx.params
  const found = (await acceptancesOf(ctx, String(ecosystem), [String(corporation)])).get(String(corporation))
  if (!found) throw notFound(`no acceptance of ecosystem ${ecosystem} by corporation ${corporation}`)
  return { acceptance: found }
}
