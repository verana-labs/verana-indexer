import type { BlockCtx } from '../../core/types'
import { asNumber } from '../_values'
import { ACCREDITATION } from '../ac/entities'

type StoreCtx = Pick<BlockCtx, 'trx' | 'store' | 'block'>

// The service entry an accreditation entry belongs to, as the processing position holds it
export async function entryOfAccreditation(ctx: StoreCtx, accreditationId: number): Promise<number> {
  const entry = await ctx.store.get(ctx.trx, ACCREDITATION, accreditationId, ctx.block.height)
  const vs = asNumber(entry?.fields.vs_id)
  if (vs === null) throw new Error(`accreditation ${accreditationId} is not indexed`)
  return vs
}

// The entry of a party named by its entry or by an accreditation; null when the event names neither
export async function partyOf(
  ctx: StoreCtx,
  vsId: number | null,
  accreditationId: number | null
): Promise<number | null> {
  if (vsId !== null) return vsId
  return accreditationId === null ? null : entryOfAccreditation(ctx, accreditationId)
}
