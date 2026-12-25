import { participationActionFieldsAt } from '../../modules/ac/derived'
import { participationKey } from '../../modules/td/participation'
import { readPointOf } from '../accreditation/actions'
import type { Body, RouteCtx } from '../framework'

// `available_actions` and `unavailable_actions` of rendered deposits for the request's `for_corporation_id`; nothing is
// added without it. The predicates read the live deposit of each participation, whichever row is shown.
export async function addParticipationActions(ctx: RouteCtx, deposits: Body[], forCorporation?: bigint): Promise<void> {
  if (forCorporation === undefined || deposits.length === 0) return
  const refs = deposits.map((d) => ({ vsId: Number(d.vs_id), schemaId: Number(d.schema_id), role: String(d.role) }))
  const fields = await participationActionFieldsAt(ctx.db, refs, await readPointOf(ctx), forCorporation)
  deposits.forEach((d, i) => {
    const f = fields.get(participationKey(refs[i]))
    if (!f) return
    d.available_actions = f.available_actions
    d.unavailable_actions = f.unavailable_actions
  })
}
