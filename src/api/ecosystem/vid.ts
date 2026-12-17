import { cleanText } from '../../core/encode'
import { toRowNumber } from '../../core/types'
import { ECOSYSTEM_VS_HISTORY } from '../../modules/ec/vs_history'
import { VID_HISTORY } from '../../modules/vs/vid_history'
import type { RouteCtx } from '../framework'

type Row = Record<string, unknown>

// A candidate: a move of an ecosystem inside its window, and a row of the former entry for the string whose life
// reaches the move's block
interface Candidate {
  ecosystemId: string
  formerVsId: string
  moveHeight: number
  acquiredHeight: number
  replacedHeight: number | null
}

const first = async (ctx: RouteCtx, q: Promise<Row | undefined>): Promise<number | null> => {
  const row = await q
  return row ? toRowNumber(row.id as string) : null
}

// Order inside the block of the move: the string was held at the move when it was taken before the move's item
// and given up after it. An event the index has no item for (a genesis row) counts as outside the block.
async function heldAtMove(ctx: RouteCtx, vid: string, c: Candidate): Promise<boolean> {
  const sameBlock = c.acquiredHeight === c.moveHeight || c.replacedHeight === c.moveHeight
  if (!sameBlock) return true
  const items = () => ctx.db('activity_items').where('height', String(c.moveHeight)).orderBy('id').first('id')
  const move = await first(
    ctx,
    items()
      .where({ entity_type: 'ECOSYSTEM', entity_key: c.ecosystemId, event_type: 'update_ecosystem' })
      .whereRaw("attributes->>'former_vs_id' = ?", [c.formerVsId])
  )
  if (move === null) return true
  if (c.acquiredHeight === c.moveHeight) {
    const taken = await first(
      ctx,
      items()
        .where({ entity_type: 'VERIFIABLE_SERVICE', entity_key: c.formerVsId })
        .whereRaw("attributes->>'vid' = ?", [vid])
    )
    if (taken !== null && taken > move) return false
  }
  if (c.replacedHeight === c.moveHeight) {
    const given = await first(
      ctx,
      items()
        .where({
          entity_type: 'VERIFIABLE_SERVICE',
          entity_key: c.formerVsId,
          event_type: 'rotate_verifiable_identifier',
        })
        .whereRaw("attributes->>'former' = ?", [vid])
    )
    if (given !== null && given < move) return false
  }
  return true
}

// Ecosystems that the string identifies through a move whose window is open at the response block and whose former
// entry held the string at the block of the move
export async function ecosystemsOfFormerVid(ctx: RouteCtx, rawVid: string, timeNs: bigint): Promise<string[]> {
  const vid = cleanText(rawVid)
  const rows = (await ctx
    .db(`${ECOSYSTEM_VS_HISTORY} as h`)
    .join(`${VID_HISTORY} as r`, 'r.vs_id', 'h.vs_id')
    .where('r.vid', vid)
    .where('h.until_height', '<=', String(ctx.height))
    .where('h.transition_until', '>', timeNs.toString())
    .whereRaw('r.acquired_height <= h.until_height')
    .whereRaw('(r.replaced_height IS NULL OR r.replaced_height >= h.until_height)')
    .select(
      'h.ecosystem_id',
      'h.vs_id as former',
      'h.until_height as move',
      'r.acquired_height',
      'r.replaced_height'
    )) as Row[]
  const out = new Set<string>()
  for (const r of rows) {
    const c: Candidate = {
      ecosystemId: String(r.ecosystem_id),
      formerVsId: String(r.former),
      moveHeight: toRowNumber(r.move as string),
      acquiredHeight: toRowNumber(r.acquired_height as string),
      replacedHeight: r.replaced_height === null ? null : toRowNumber(r.replaced_height as string),
    }
    if (!out.has(c.ecosystemId) && (await heldAtMove(ctx, vid, c))) out.add(c.ecosystemId)
  }
  return [...out]
}
