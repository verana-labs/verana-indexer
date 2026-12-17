import { encodeInt64, encodeTimeNs } from '../../core/encode'
import { blockTimeNs } from '../../core/store/block_time'
import { VersionStore } from '../../core/store/store'
import { timeText, wholeSecondsNs } from '../../modules/_values'
import { checkAcceptance } from '../../modules/gf/acceptance_rows'
import { type Body, badRequest, notFound, type RouteCtx, responseTimeNs } from '../framework'

const store = new VersionStore()

// Entry ids are numbers of the store: a larger id exists in no row
const MAX_STORED_ID = BigInt(Number.MAX_SAFE_INTEGER)

// The last block at or before t up to the response block; null before the first one
export async function blockAtOrBefore(ctx: RouteCtx, tNs: bigint): Promise<number | null> {
  let found: number | null = null
  for (const segment of ctx.state.segments) {
    if (segment.initialHeight > ctx.height) break
    const first = await blockTimeNs(ctx.db, segment.initialHeight)
    if (first === null || first > tNs) break
    let low = segment.initialHeight
    let high = Math.min(segment.lastHeight ?? ctx.height, ctx.height)
    while (low < high) {
      const mid = Math.ceil((low + high) / 2)
      const at = await blockTimeNs(ctx.db, mid)
      if (at !== null && at <= tNs) low = mid
      else high = mid - 1
    }
    found = low
  }
  return found
}

// Check Acceptance of a corporation for an ecosystem at the time t, on the state of the block it selects
export async function checkAcceptanceRoute(ctx: RouteCtx): Promise<Body> {
  const { ecosystem_id: ecosystem, corporation_id: corporation } = ctx.params
  if ((ecosystem as bigint) > MAX_STORED_ID || (corporation as bigint) > MAX_STORED_ID)
    throw notFound(`ecosystem ${ecosystem} or corporation ${corporation} does not exist`)
  const responseTime = await responseTimeNs(ctx)
  let tNs = responseTime
  let height = ctx.height
  if (ctx.params.at !== undefined) {
    tNs = wholeSecondsNs(ctx.params.at as bigint)
    if (tNs > responseTime) throw badRequest('at is later than the time of the response block')
    const selected = await blockAtOrBefore(ctx, tNs)
    if (selected === null) throw notFound('no block at or before the time')
    height = selected
  }
  const check = await checkAcceptance(store, ctx.db, Number(ecosystem), Number(corporation), tNs, height)
  if (check === null)
    throw notFound(`ecosystem ${ecosystem} or corporation ${corporation} does not exist at block ${height}`)
  if (check.versionInForceGfvId === null)
    throw notFound(`version ${check.versionInForce} of ecosystem ${ecosystem} is not indexed`)
  const bar = await ctx
    .db('ecosystem_bar_v')
    .where({ ecosystem_id: String(ecosystem), corporation_id: String(corporation), deleted: false })
    .where('valid_from', '<=', String(height))
    .where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(height)))
    .first('entry_id')
  const barred = bar !== undefined
  return {
    ecosystem_id: encodeInt64(ecosystem),
    corporation_id: encodeInt64(corporation),
    at: encodeTimeNs(tNs, ctx.params.at === undefined ? 'sub' : 'seconds'),
    evaluated_height: encodeInt64(height),
    controller_corporation_id:
      check.controllerCorporationId === null ? null : encodeInt64(check.controllerCorporationId),
    is_controller: check.isController,
    version_in_force: check.versionInForce,
    version_in_force_gfv_id: encodeInt64(check.versionInForceGfvId),
    active_since: timeText(check.activeSince),
    acceptance_deadline: timeText(check.acceptanceDeadline),
    accepted_version: check.acceptedVersion,
    accepted_at: timeText(check.acceptedAt),
    accepted: check.accepted,
    in_grace: check.inGrace,
    passes: check.passes,
    barred_in_ecosystem: barred,
    may_act: check.isController || (check.passes && !barred),
  }
}
