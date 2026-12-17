import { encodeInt64, encodeTimeNs } from '../../core/encode'
import { toNs } from '../../core/types'
import { type Body, notFound, type RouteCtx, responseTimeNs } from '../framework'
import { versionsOf } from './view'

// The acceptance of a corporation for an ecosystem, 404 when it has none at the response block
export async function getAcceptance(ctx: RouteCtx): Promise<Body> {
  const { ecosystem_id: ecosystem, corporation_id: corporation } = ctx.params
  const acceptance = await versionsOf(ctx, 'ecosystem_acceptance_v', 'a')
    .where('a.ecosystem_id', String(ecosystem))
    .where('a.corporation_id', String(corporation))
    .first('a.version', 'a.accepted')
  const owner = await versionsOf(ctx, 'ecosystem_v', 'e')
    .where('e.entry_id', String(ecosystem))
    .first('e.active_version', 'e.acceptance_deadline')
  if (!acceptance || !owner) throw notFound(`no acceptance of ecosystem ${ecosystem} by corporation ${corporation}`)
  const inForce = Number(owner.active_version)
  const current = Number(acceptance.version) === inForce
  const deadline = owner.acceptance_deadline === null ? null : toNs(owner.acceptance_deadline)
  return {
    acceptance: {
      ecosystem_id: encodeInt64(ecosystem),
      corporation_id: encodeInt64(corporation),
      version: Number(acceptance.version),
      accepted: encodeTimeNs(toNs(acceptance.accepted), 'seconds'),
      version_in_force: inForce,
      current,
      in_grace: !current && deadline !== null && (await responseTimeNs(ctx)) < deadline,
    },
  }
}
