import type { Fields, Handler, HandlerCtx, SeedRecord } from '../../core/types'
import type { ModuleUnit } from '../_unit'
import { text } from '../_values'
import { roleName } from '../ac/roles'
import { listIn } from '../co/seed'
import { addDecimal, subDecimal } from './decimal'
import { applyDepositChange, ensureLiveDeposit, liveDeposit, participationOfEvent } from './deposit'
import { PARTICIPATION_TRUST_DEPOSIT_TYPE, participationKey } from './participation'

// A change of the ledger columns of a deposit: no item, the TrustDeposit side and the history items come with the
// ledger events of the deposit module
const refOf = (ctx: HandlerCtx) => {
  const ref = participationOfEvent(ctx.event)
  if (ref === null) throw new Error(`${ctx.event.type} names no participation`)
  return ref
}

// Units minted: the deposit is created when absent
const mintTrustUnits: Handler = async (ctx) => {
  const slot = await ensureLiveDeposit(ctx, refOf(ctx))
  await applyDepositChange(
    ctx,
    slot,
    {
      tu: addDecimal(slot.fields.tu, ctx.event.attrs.minted_tu),
      fiat_cost: addDecimal(slot.fields.fiat_cost, ctx.event.attrs.minted_fiat),
    },
    { item: false }
  )
}

// The participation form of repay_slash: the debt returns to the units and the cost basis; the network form names no
// participation and changes none
const repaySlash: Handler = async (ctx) => {
  const ref = participationOfEvent(ctx.event)
  if (ref === null) return
  const slot = await liveDeposit(ctx, ref)
  if (slot === null) throw new Error(`repay_slash: no live deposit of ${participationKey(ref)}`)
  const { debt_tu: tu, debt_fiat: fiat } = ctx.event.attrs
  await applyDepositChange(
    ctx,
    slot,
    {
      tu: addDecimal(slot.fields.tu, tu),
      fiat_cost: addDecimal(slot.fields.fiat_cost, fiat),
      unrepaid_slash: subDecimal(slot.fields.unrepaid_slash, tu),
      unrepaid_fiat: subDecimal(slot.fields.unrepaid_fiat, fiat),
    },
    { item: false }
  )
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
}
