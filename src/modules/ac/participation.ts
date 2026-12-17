import type { Handler, HandlerCtx } from '../../core/types'
import type { ModuleUnit } from '../_unit'
import { addDecimal, subDecimal } from '../td/decimal'
import { applyDepositChange, ensureLiveDeposit, liveDeposit, participationOfEvent } from '../td/deposit'
import { participationKey } from '../td/participation'

const refOf = (ctx: HandlerCtx) => {
  const ref = participationOfEvent(ctx.event)
  if (ref === null) throw new Error(`${ctx.event.type} names no participation`)
  return ref
}

// Exclusion set or lifted: a deposit is created on exclude, and one left empty by a lift ends
const setParticipationExclusion: Handler = async (ctx) => {
  const ref = refOf(ctx)
  const excluded = ctx.event.attrs.excluded === 'true'
  const slot = excluded ? await ensureLiveDeposit(ctx, ref) : await liveDeposit(ctx, ref)
  if (slot === null) throw new Error(`set_participation_exclusion: no live deposit of ${participationKey(ref)}`)
  await applyDepositChange(ctx, slot, { excluded }, { item: false })
}

// Ecosystem slash: units and cost basis move to the debt, the count rises, and the participation is excluded on request
const slashParticipationTrustDeposit: Handler = async (ctx) => {
  const ref = refOf(ctx)
  const slot = await liveDeposit(ctx, ref)
  if (slot === null) throw new Error(`slash_participation_trust_deposit: no live deposit of ${participationKey(ref)}`)
  const { tu_amount: tu, slashed_fiat: fiat, exclude } = ctx.event.attrs
  await applyDepositChange(
    ctx,
    slot,
    {
      tu: subDecimal(slot.fields.tu, tu),
      fiat_cost: subDecimal(slot.fields.fiat_cost, fiat),
      unrepaid_slash: addDecimal(slot.fields.unrepaid_slash, tu),
      unrepaid_fiat: addDecimal(slot.fields.unrepaid_fiat, fiat),
      slash_count: Number(slot.fields.slash_count ?? 0) + 1,
      excluded: slot.fields.excluded === true || exclude === 'true',
    },
    { item: false }
  )
}

// The ac events that change a participation deposit without changing an entry; the ledger columns only
export const participationAcUnit: ModuleUnit = {
  handlers: {
    'ac/set_participation_exclusion': setParticipationExclusion,
    'ac/slash_participation_trust_deposit': slashParticipationTrustDeposit,
  },
}
