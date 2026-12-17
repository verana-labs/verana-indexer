import { fieldOf } from '../../core/encode'
import {
  type Batch,
  type BlockCtx,
  type Db,
  type Handler,
  type SeedCtx,
  type TickSource,
  type Trx,
  toNs,
  toRowNumber,
} from '../../core/types'
import { listIn } from '../co/seed'
import { allowanceExpiryNs, termsExpiryNs } from './allowance_expiry'
import { canonicalAccount } from './values'

export const SLOT_TABLE = 'feegrant_slot'

export const MSG_GRANT_ALLOWANCE = '/cosmos.feegrant.v1beta1.MsgGrantAllowance'
export const MSG_GRANT_DELEGATE_AUTHORIZATION = '/verana.de.v1.MsgGrantDelegateAuthorization'
export const MSG_GRANT_SPONSORSHIP = '/verana.de.v1.MsgGrantSponsorship'

export interface SlotRow {
  granter: string
  grantee: string
  validFrom: number
  validTo: number | null
  // instant a prune ends the allowance, null when none
  expiresAt: bigint | null
}

type Row = Record<string, unknown>

const toSlot = (r: Row): SlotRow => ({
  granter: String(r.granter),
  grantee: String(r.grantee),
  validFrom: toRowNumber(r.valid_from as string),
  validTo: r.valid_to === null ? null : toRowNumber(r.valid_to as string),
  expiresAt: r.expires_at === null ? null : toNs(r.expires_at as string),
})

// Key of a slot in sets and maps, equal for both cases of the two addresses
export const slotKey = (granter: string, grantee: string): string => `${granter.toLowerCase()}|${grantee.toLowerCase()}`

// The slot holds an allowance from `height`; a slot that holds one only has its `expires_at` replaced
export async function openSlot(
  trx: Trx,
  granter: string,
  grantee: string,
  height: number,
  expiresAtNs: bigint | null
): Promise<void> {
  const g = canonicalAccount(granter)
  const e = canonicalAccount(grantee)
  const expires = expiresAtNs === null ? null : expiresAtNs.toString()
  const open = await trx(SLOT_TABLE)
    .where({ granter: g, grantee: e })
    .whereNull('valid_to')
    .update({ expires_at: expires })
  if (open > 0) return
  await trx(SLOT_TABLE).insert({
    granter: g,
    grantee: e,
    valid_from: String(height),
    valid_to: null,
    expires_at: expires,
  })
}

// The allowance is gone from `height`; false when the slot held none. A span that would be empty is dropped.
export async function closeSlot(trx: Trx, granter: string, grantee: string, height: number): Promise<boolean> {
  const where = { granter: canonicalAccount(granter), grantee: canonicalAccount(grantee) }
  const open = (await trx(SLOT_TABLE).where(where).whereNull('valid_to').first()) as Row | undefined
  if (!open) return false
  if (toRowNumber(open.valid_from as string) >= height) {
    await trx(SLOT_TABLE)
      .where(where)
      .where('valid_from', open.valid_from as string)
      .delete()
  } else {
    await trx(SLOT_TABLE)
      .where(where)
      .whereNull('valid_to')
      .update({ valid_to: String(height) })
  }
  return true
}

// The span of the slot that holds an allowance at `height`, null when it holds none
export async function slotAt(db: Db, granter: string, grantee: string, height: number): Promise<SlotRow | null> {
  const row = (await db(SLOT_TABLE)
    .where({ granter: canonicalAccount(granter), grantee: canonicalAccount(grantee) })
    .where('valid_from', '<=', String(height))
    .andWhere((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(height)))
    .first()) as Row | undefined
  return row ? toSlot(row) : null
}

// `slotKey`s of the pairs whose slot holds an allowance at `height`, in one query
export async function slotsPresent(
  db: Db,
  pairs: { granter: string; grantee: string }[],
  height: number
): Promise<Set<string>> {
  const out = new Set<string>()
  if (pairs.length === 0) return out
  const wanted = new Map(pairs.map((p) => [slotKey(p.granter, p.grantee), p]))
  const rows = (await db(SLOT_TABLE)
    .whereIn('grantee', [...new Set([...wanted.values()].map((p) => p.grantee.toLowerCase()))])
    .whereIn('granter', [...new Set([...wanted.values()].map((p) => p.granter.toLowerCase()))])
    .where('valid_from', '<=', String(height))
    .andWhere((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(height)))
    .select('granter', 'grantee')) as Row[]
  for (const r of rows) {
    const key = `${String(r.granter)}|${String(r.grantee)}`
    if (wanted.has(key)) out.add(key)
  }
  return out
}

// Every open slot, for the restart compare
async function openSlots(trx: Trx): Promise<SlotRow[]> {
  return ((await trx(SLOT_TABLE).whereNull('valid_to').select('*')) as Row[]).map(toSlot)
}

// When the allowance the batch's message puts in the slot is pruned
export function slotExpiryOfBatch(batch: Batch): bigint | null {
  const msg = batch.msg
  if (!msg) return null
  switch (msg.typeUrl) {
    case MSG_GRANT_ALLOWANCE:
      return allowanceExpiryNs(fieldOf(msg.value, 'allowance'))
    case MSG_GRANT_DELEGATE_AUTHORIZATION:
      return termsExpiryNs(fieldOf(msg.value, 'feegrant_spend_limit_period'), fieldOf(msg.value, 'expiration'))
    case MSG_GRANT_SPONSORSHIP:
      return termsExpiryNs(fieldOf(msg.value, 'period'), fieldOf(msg.value, 'expiration'))
    default:
      return null
  }
}

// set_feegrant, at any origin
export const setFeegrant: Handler = async (ctx) => {
  const { granter, grantee } = ctx.event.attrs
  const expires = slotExpiryOfBatch(ctx.batch)
  await openSlot(ctx.trx, granter, grantee, ctx.block.height, expires)
  if (expires !== null) ctx.scheduleAt(expires)
}

// revoke_feegrant, at any origin: a revocation, and an exhausted allowance in the fee deduction of a transaction
export const revokeFeegrant: Handler = async (ctx) => {
  const { granter, grantee } = ctx.event.attrs
  await closeSlot(ctx.trx, granter, grantee, ctx.block.height)
}

// use_feegrant and update_feegrant change a balance, never the slot
export const noSlotChange: Handler = () => undefined

export const slotHandlers: Record<string, Handler> = {
  'feegrant/set_feegrant': setFeegrant,
  'feegrant/revoke_feegrant': revokeFeegrant,
  'feegrant/use_feegrant': noSlotChange,
  'feegrant/update_feegrant': noSlotChange,
}

// An allowance the end blocker or a prune removes leaves the slot at its `expires_at`, with no event
export const slotExpiry: TickSource = {
  name: 'feegrant_slot_expiry',
  async nextDue(trx: Trx): Promise<bigint | null> {
    const row = (await trx(SLOT_TABLE)
      .whereNull('valid_to')
      .whereNotNull('expires_at')
      .min('expires_at as due')
      .first()) as { due: string | null } | undefined
    return row?.due ? toNs(row.due) : null
  },
  async run(ctx: BlockCtx, height: number, timeNs: bigint): Promise<void> {
    const due = ctx
      .trx(SLOT_TABLE)
      .whereNull('valid_to')
      .whereNotNull('expires_at')
      .where('expires_at', '<=', timeNs.toString())
    await due.clone().where('valid_from', '>=', String(height)).delete()
    await due.clone().update({ valid_to: String(height) })
  },
}

interface Exported {
  granter: string
  grantee: string
  expiresAt: bigint | null
}

// The x/feegrant `allowances[]` of a genesis as the node imports them, expired ones dropped
export function exportedSlots(appState: unknown, genesisTimeNs: bigint): Exported[] {
  const out = new Map<string, Exported>()
  for (const a of listIn(appState, 'feegrant', 'allowances')) {
    const expiresAt = allowanceExpiryNs(a.allowance)
    if (expiresAt !== null && expiresAt <= genesisTimeNs) continue
    const granter = canonicalAccount(String(a.granter))
    const grantee = canonicalAccount(String(a.grantee))
    out.set(`${granter}|${grantee}`, { granter, grantee, expiresAt })
  }
  return [...out.values()]
}

// Makes the slots the genesis: a first seed opens them, a restart ends and opens the differences
export async function seedSlots(appState: unknown, ctx: SeedCtx): Promise<void> {
  const { trx, genesis } = ctx
  const exported = exportedSlots(appState, genesis.genesisTimeNs)
  const wanted = new Map(exported.map((s) => [`${s.granter}|${s.grantee}`, s]))
  for (const open of await openSlots(trx)) {
    const key = `${open.granter}|${open.grantee}`
    if (!wanted.has(key)) await closeSlot(trx, open.granter, open.grantee, genesis.initialHeight)
  }
  const held = new Set((await openSlots(trx)).map((s) => `${s.granter}|${s.grantee}`))
  for (const s of exported) {
    const key = `${s.granter}|${s.grantee}`
    if (held.has(key))
      await trx(SLOT_TABLE)
        .where({ granter: s.granter, grantee: s.grantee })
        .whereNull('valid_to')
        .update({ expires_at: s.expiresAt === null ? null : s.expiresAt.toString() })
    else await openSlot(trx, s.granter, s.grantee, genesis.initialHeight, s.expiresAt)
  }
}
