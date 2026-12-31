import { cleanText } from '../../core/encode'
import { ECOSYSTEM_VS_HISTORY } from '../../modules/ec/vs_history'
import { VID_HISTORY } from '../../modules/vs/vid_history'
import type { RouteCtx } from '../framework'

// Ecosystems that the string identifies through a move whose window is open at the response block and whose former
// entry holds the string at the end of the block of the move, as the resolver matches them
export async function ecosystemsOfFormerVid(ctx: RouteCtx, rawVid: string, timeNs: bigint): Promise<string[]> {
  const rows = (await ctx
    .db(`${ECOSYSTEM_VS_HISTORY} as h`)
    .join(`${VID_HISTORY} as r`, 'r.vs_id', 'h.vs_id')
    .where('r.vid', cleanText(rawVid))
    .where('h.until_height', '<=', String(ctx.height))
    .where('h.transition_until', '>', timeNs.toString())
    .whereRaw('r.acquired_height <= h.until_height')
    .whereRaw('(r.replaced_height IS NULL OR r.replaced_height > h.until_height)')
    .distinct('h.ecosystem_id')) as { ecosystem_id: unknown }[]
  return rows.map((r) => String(r.ecosystem_id))
}
