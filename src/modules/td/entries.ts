import { dispatchKey } from '../../core/apply/event_key'
import type { HandlerCtx } from '../../core/types'
import { applyDepositChange, type DepositChange, ensureLiveDeposit, liveDeposit, participationOfEvent } from './deposit'

// The events that list an entry in its participation, and those that drop it
const ADDS = new Set(['ac/start_onboarding', 'ac/create_root_accreditation', 'ac/self_create_accreditation'])
const DROPS = new Set(['ac/revoke_accreditation', 'ac/withdraw_onboarding_request', 'ac/expire_accreditation'])

const idsOf = (list: unknown): bigint[] => (Array.isArray(list) ? list.map((v) => BigInt(v as string)) : [])

// Lists or drops the entry of the event in its participation deposit: the deposit is created when absent, and an
// emptied one ends at the last change of the batch. Call it after the entry itself was written. A withdrawal that keeps
// the entry changes nothing.
export async function applyEntryEvent(ctx: HandlerCtx): Promise<DepositChange | null> {
  const type = dispatchKey(ctx.event)
  const ref = participationOfEvent(ctx.event)
  if (ref === null) return null
  const id = BigInt(ctx.event.attrs.accreditation_id)
  if (ADDS.has(type)) {
    const slot = await ensureLiveDeposit(ctx, ref)
    const held = idsOf(slot.fields.accreditation_ids)
    if (held.includes(id)) throw new Error(`entry ${id} is already listed by ${slot.key}`)
    return applyDepositChange(ctx, slot, { accreditation_ids: [...held, id] })
  }
  if (!DROPS.has(type)) throw new Error(`${type} does not change the entries of a participation`)
  const slot = await liveDeposit(ctx, ref)
  if (slot === null) throw new Error(`no live deposit lists entry ${id}`)
  const held = idsOf(slot.fields.accreditation_ids)
  if (!held.includes(id)) throw new Error(`entry ${id} is not listed by ${slot.key}`)
  return applyDepositChange(ctx, slot, { accreditation_ids: held.filter((v) => v !== id) })
}
