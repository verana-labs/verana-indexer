import { canonicalJson } from '../../core/encode'
import type { ActivityItem, BlockCtx, Fields, HandlerCtx, Json } from '../../core/types'
import { decimalOf } from './decimal'
import { emptyTrustDepositFields, TRUST_DEPOSIT } from './trust_deposit'

export const ZERO = decimalOf(BigInt(0))

type StoreCtx = Pick<BlockCtx, 'trx' | 'store' | 'block'>

// The deposit row of a corporation. `created` rows have no version until the change is applied: `fields` is the zero
// state.
export interface TrustDepositSlot {
  corporationId: number
  fields: Fields
  created: boolean
}

// The deposit of a corporation at the block, null when it has none
export async function trustDepositOf(ctx: StoreCtx, corporationId: number): Promise<TrustDepositSlot | null> {
  const version = await ctx.store.get(ctx.trx, TRUST_DEPOSIT, corporationId, ctx.block.height)
  return version ? { corporationId, fields: version.fields, created: false } : null
}

// The deposit of a corporation, or the zero state of one the change creates
export async function ensureTrustDeposit(ctx: StoreCtx, corporationId: number): Promise<TrustDepositSlot> {
  return (
    (await trustDepositOf(ctx, corporationId)) ?? {
      corporationId,
      fields: emptyTrustDepositFields(corporationId),
      created: true,
    }
  )
}

export async function requireTrustDeposit(ctx: HandlerCtx, corporationId: number): Promise<TrustDepositSlot> {
  const slot = await trustDepositOf(ctx, corporationId)
  if (slot === null) throw new Error(`${ctx.event.type}: corporation ${corporationId} has no trust deposit`)
  return slot
}

const encoded = (name: string, value: unknown): string => {
  const field = TRUST_DEPOSIT.fields.find((f) => f.name === name)
  return canonicalJson((value === null || value === undefined ? null : (field?.encode(value) ?? value)) as Json)
}

// The item first (it reads `previous`), then the version. The item carries the fields the change alters, and the whole
// state for a deposit it creates.
export async function applyTrustDepositChange(
  ctx: HandlerCtx,
  slot: TrustDepositSlot,
  patch: Fields
): Promise<{ item: ActivityItem; fields: Fields }> {
  const after: Fields = { ...slot.fields, ...patch }
  const changes: Fields = {}
  const names = slot.created ? Object.keys(after) : Object.keys(patch)
  for (const name of names) {
    if (slot.created || encoded(name, patch[name]) !== encoded(name, slot.fields[name])) changes[name] = after[name]
  }
  const key = String(slot.corporationId)
  const item = await ctx.items.emit(ctx, TRUST_DEPOSIT, slot.corporationId, key, changes)
  await ctx.store.write(ctx.trx, TRUST_DEPOSIT, slot.corporationId, ctx.block.height, slot.created ? after : patch)
  return { item, fields: after }
}
