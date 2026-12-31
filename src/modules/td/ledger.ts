import { shortMsgName } from '../../core/activity/msg_type'
import type { ActivityItem, Fields, Handler, HandlerCtx, SeedRecord } from '../../core/types'
import type { ModuleUnit } from '../_unit'
import { text } from '../_values'
import { roleName } from '../ac/roles'
import { listIn } from '../co/seed'
import { addNetworkRepay } from '../stats/m7_metrics'
import { seedParticipationMetrics } from '../stats/participation_seed'
import { addEcosystemRepaidTu } from '../stats/walk'
import { applyBarEvent } from './bar_ops'
import { addDecimal, scaledOf } from './decimal'
import { applyDepositChange, ensureLiveDeposit, liveDeposit, participationOfEvent } from './deposit'
import { insertMint, mintLinksOfBatch } from './mints'
import { PARTICIPATION_TRUST_DEPOSIT_TYPE, participationKey } from './participation'
import { ecosystemOfSchema, recordSanction } from './sanction_ops'
import { applyTrustDepositChange, ensureTrustDeposit, requireTrustDeposit, ZERO } from './trust_deposit_ops'

const refOf = (ctx: HandlerCtx) => {
  const ref = participationOfEvent(ctx.event)
  if (ref === null) throw new Error(`${ctx.event.type} names no participation`)
  return ref
}

// Units minted: the deposit of the participation and the corporation's are created when absent, and the mint is a row
// of its own. The validation it belongs to is named by the closing event of the batch, which follows it.
const mintTrustUnits: Handler = async (ctx) => {
  const a = ctx.event.attrs
  const ref = refOf(ctx)
  const slot = await ensureLiveDeposit(ctx, ref)
  await applyDepositChange(ctx, slot, {
    tu: addDecimal(slot.fields.tu, a.minted_tu),
    fiat_cost: addDecimal(slot.fields.fiat_cost, a.minted_fiat),
  })
  const corporationId = Number(a.corporation_id)
  const td = await ensureTrustDeposit(ctx, corporationId)
  await applyTrustDepositChange(ctx, td, {
    tu: addDecimal(td.fields.tu, a.minted_tu),
    fiat_cost: addDecimal(td.fields.fiat_cost, a.minted_fiat),
  })
  await insertMint(ctx.trx, {
    height: ctx.block.height,
    timeNs: ctx.block.timeNs,
    txHash: ctx.batch.txHash,
    msgIndex: ctx.batch.msgIndex,
    msg: ctx.batch.msg ? shortMsgName(ctx.batch.msg.typeUrl) : null,
    corporationId,
    vsId: ref.vsId,
    schemaId: ref.schemaId,
    role: ref.role,
    ecosystemId: await ecosystemOfSchema(ctx, ref.schemaId),
    amount: a.amount,
    mintedTu: a.minted_tu,
    mintedFiat: a.minted_fiat,
    tuPegValue: a.tu_peg_value,
    accreditationId: mintLinksOfBatch(ctx.batch.events).accreditationId,
  })
}

// repay_slash. The network form brings the corporation's debt back into its units and cost basis; the participation form
// does the same for the deposit and, on the corporation's side, only restores the units and cost.
const repaySlash: Handler = async (ctx) => {
  const a = ctx.event.attrs
  const ref = participationOfEvent(ctx.event)
  const corporationId = Number(a.corporation_id)
  const td = await requireTrustDeposit(ctx, corporationId)
  const sums = { tu: addDecimal(td.fields.tu, a.debt_tu), fiat_cost: addDecimal(td.fields.fiat_cost, a.debt_fiat) }
  const repayment = {
    corporationId,
    debtTu: a.debt_tu,
    debtFiat: a.debt_fiat,
    repayAmount: a.repay_amount ?? '0',
    fundingAccount: a.funding_account ?? null,
  }
  if (ref === null) {
    const { item } = await applyTrustDepositChange(ctx, td, { ...sums, unrepaid_slash: ZERO, unrepaid_fiat: ZERO })
    await recordSanction(ctx, item, repayment)
    addNetworkRepay(ctx, corporationId, scaledOf(a.debt_tu))
    return
  }
  const slot = await liveDeposit(ctx, ref)
  if (slot === null) throw new Error(`repay_slash: no live deposit of ${participationKey(ref)}`)
  const change = await applyDepositChange(ctx, slot, {
    tu: addDecimal(slot.fields.tu, a.debt_tu),
    fiat_cost: addDecimal(slot.fields.fiat_cost, a.debt_fiat),
    unrepaid_slash: ZERO,
    unrepaid_fiat: ZERO,
  })
  await applyTrustDepositChange(ctx, td, sums)
  await addEcosystemRepaidTu(ctx, ref, scaledOf(a.debt_tu))
  await applyBarEvent(ctx, ref)
  await recordSanction(ctx, change.item as ActivityItem, { ...repayment, ptdEntryId: slot.entryId, participation: ref })
}

// td.participation_trust_deposits[] of the export, in its order
export function seedParticipationDeposits(appState: unknown): SeedRecord[] {
  return listIn(appState, 'td', 'participation_trust_deposits').map((d) => {
    const role = roleName(d.role)
    if (role === null) throw new Error(`genesis participation deposit: unknown role ${text(d.role)}`)
    const ref = { vsId: Number(d.vs_id), schemaId: Number(d.schema_id), role }
    const fields: Fields = {
      vs_id: ref.vsId,
      schema_id: ref.schemaId,
      role,
      tu: text(d.tu),
      fiat_cost: text(d.fiat_cost),
      unrepaid_slash: text(d.unrepaid_slash),
      unrepaid_fiat: text(d.unrepaid_fiat),
      slash_count: Number(d.slash_count ?? 0),
      excluded: d.excluded === true,
      accreditation_ids: (Array.isArray(d.accreditation_ids) ? d.accreditation_ids : []).map((v) => BigInt(text(v))),
    }
    return { entityType: PARTICIPATION_TRUST_DEPOSIT_TYPE, key: participationKey(ref), fields }
  })
}

// The participation deposit store: the genesis seeding and the td events that change a deposit
export const ledgerUnit: ModuleUnit = {
  handlers: { 'td/mint_trust_units': mintTrustUnits, 'td/repay_slash': repaySlash },
  seed: seedParticipationDeposits,
  seedEffects: seedParticipationMetrics,
}
