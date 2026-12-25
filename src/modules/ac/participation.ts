import type { ActivityItem, Handler, HandlerCtx } from '../../core/types'
import type { ModuleUnit } from '../_unit'
import { addEcosystemSlashedTu, addSlashEvent } from '../stats/walk'
import { applyBarEvent } from '../td/bar_ops'
import { addDecimal, scaledOf, subDecimal } from '../td/decimal'
import { applyDepositChange, ensureLiveDeposit, liveDeposit, participationOfEvent } from '../td/deposit'
import { participationKey } from '../td/participation'
import { ownerOfEntry, recordSanction } from '../td/sanction_ops'
import { applyTrustDepositChange, requireTrustDeposit } from '../td/trust_deposit_ops'

const refOf = (ctx: HandlerCtx) => {
  const ref = participationOfEvent(ctx.event)
  if (ref === null) throw new Error(`${ctx.event.type} names no participation`)
  return ref
}

// Exclusion set or lifted: a deposit is created on exclude, and one left empty by a lift ends with the item that lifts it
const setParticipationExclusion: Handler = async (ctx) => {
  const ref = refOf(ctx)
  const excluded = ctx.event.attrs.excluded === 'true'
  const slot = excluded ? await ensureLiveDeposit(ctx, ref) : await liveDeposit(ctx, ref)
  if (slot === null) throw new Error(`set_participation_exclusion: no live deposit of ${participationKey(ref)}`)
  const change = await applyDepositChange(ctx, slot, { excluded })
  await applyBarEvent(ctx, ref)
  const corporationId = ctx.event.attrs.corporation_id
  await recordSanction(ctx, change.item as ActivityItem, {
    corporationId: corporationId === undefined ? await ownerOfEntry(ctx, ref.vsId) : Number(corporationId),
    ptdEntryId: slot.entryId,
    excluded,
    participation: ref,
  })
}

// Ecosystem slash: the deposit's units and cost move to its debt and the count rises, the corporation's deposit loses
// them, and the participation is excluded on request.
const slashParticipationTrustDeposit: Handler = async (ctx) => {
  const ref = refOf(ctx)
  const { corporation_id, tu_amount: tu, slashed_fiat: fiat, exclude } = ctx.event.attrs
  const slot = await liveDeposit(ctx, ref)
  if (slot === null) throw new Error(`slash_participation_trust_deposit: no live deposit of ${participationKey(ref)}`)
  const change = await applyDepositChange(ctx, slot, {
    tu: subDecimal(slot.fields.tu, tu),
    fiat_cost: subDecimal(slot.fields.fiat_cost, fiat),
    unrepaid_slash: addDecimal(slot.fields.unrepaid_slash, tu),
    unrepaid_fiat: addDecimal(slot.fields.unrepaid_fiat, fiat),
    slash_count: Number(slot.fields.slash_count ?? 0) + 1,
    excluded: slot.fields.excluded === true || exclude === 'true',
  })
  await addSlashEvent(ctx, ref)
  await addEcosystemSlashedTu(ctx, ref, scaledOf(tu))
  const td = await requireTrustDeposit(ctx, Number(corporation_id))
  await applyTrustDepositChange(ctx, td, {
    tu: subDecimal(td.fields.tu, tu),
    fiat_cost: subDecimal(td.fields.fiat_cost, fiat),
  })
  await applyBarEvent(ctx, ref)
  await recordSanction(ctx, change.item as ActivityItem, {
    corporationId: Number(corporation_id),
    ptdEntryId: slot.entryId,
    exclude: exclude === 'true',
    tuAmount: tu,
    slashedFiat: fiat,
    participation: ref,
  })
}

// The ac events that change a participation deposit without changing an entry: the ledger columns, the corporation's
// deposit, the bars and the sanction rows
export const participationAcUnit: ModuleUnit = {
  handlers: {
    'ac/set_participation_exclusion': setParticipationExclusion,
    'ac/slash_participation_trust_deposit': slashParticipationTrustDeposit,
  },
}
