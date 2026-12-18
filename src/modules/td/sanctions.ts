import type { ActivityItem, Handler, HandlerCtx, SeedRecord } from '../../core/types'
import type { ModuleUnit } from '../_unit'
import { text } from '../_values'
import { listIn } from '../co/seed'
import { addNetworkSlash } from '../stats/m7_metrics'
import { barKey, ECOSYSTEM_BAR_TYPE, entriesOf } from './bars'
import { addDecimal, scaledOf, subDecimal } from './decimal'
import { recordSanction } from './sanction_ops'
import { TRUST_DEPOSIT_TYPE } from './trust_deposit'
import { applyTrustDepositChange, ensureTrustDeposit, requireTrustDeposit } from './trust_deposit_ops'

const corporationOf = (ctx: HandlerCtx): number => {
  const id = Number(ctx.event.attrs.corporation_id)
  if (!Number.isSafeInteger(id) || id <= 0) throw new Error(`${ctx.event.type}: no corporation_id`)
  return id
}

// Network slash: units and cost basis move to the corporation's debt, the count rises, and the corporation is excluded on
// request. The participation deposits are not touched.
const slashTrustDeposit: Handler = async (ctx) => {
  const { tu_amount: tu, fiat_amount: fiat, exclude } = ctx.event.attrs
  const corporationId = corporationOf(ctx)
  const slot = await requireTrustDeposit(ctx, corporationId)
  const { item } = await applyTrustDepositChange(ctx, slot, {
    tu: subDecimal(slot.fields.tu, tu),
    fiat_cost: subDecimal(slot.fields.fiat_cost, fiat),
    unrepaid_slash: addDecimal(slot.fields.unrepaid_slash, tu),
    unrepaid_fiat: addDecimal(slot.fields.unrepaid_fiat, fiat),
    slash_count: Number(slot.fields.slash_count ?? 0) + 1,
    excluded: slot.fields.excluded === true || exclude === 'true',
  })
  addNetworkSlash(ctx, corporationId, scaledOf(tu))
  await recordSanction(ctx, item, { corporationId, exclude: exclude === 'true', tuAmount: tu, slashedFiat: fiat })
}

// The corporation's exclusion set or lifted; a deposit is created on exclude
const setCorporationExclusion: Handler = async (ctx) => {
  const corporationId = corporationOf(ctx)
  const excluded = ctx.event.attrs.excluded === 'true'
  const slot = excluded ? await ensureTrustDeposit(ctx, corporationId) : await requireTrustDeposit(ctx, corporationId)
  const { item } = await applyTrustDepositChange(ctx, slot, { excluded })
  await recordSanction(ctx, item as ActivityItem, { corporationId, excluded })
}

// td.trust_deposits[] of the export
export function seedTrustDeposits(appState: unknown): SeedRecord[] {
  return listIn(appState, 'td', 'trust_deposits').map((d) => ({
    entityType: TRUST_DEPOSIT_TYPE,
    key: text(d.corporation_id),
    fields: {
      corporation_id: Number(d.corporation_id),
      tu: text(d.tu),
      fiat_cost: text(d.fiat_cost),
      unrepaid_slash: text(d.unrepaid_slash),
      unrepaid_fiat: text(d.unrepaid_fiat),
      slash_count: Number(d.slash_count ?? 0),
      excluded: d.excluded === true,
    },
  }))
}

// td.ecosystem_bars[] of the export, with the participations in the order the export lists them
export function seedEcosystemBars(appState: unknown): SeedRecord[] {
  return listIn(appState, 'td', 'ecosystem_bars').map((b) => ({
    entityType: ECOSYSTEM_BAR_TYPE,
    key: barKey(text(b.ecosystem_id), text(b.corporation_id)),
    fields: {
      ecosystem_id: Number(b.ecosystem_id),
      corporation_id: Number(b.corporation_id),
      participations: entriesOf(b.participations),
    },
  }))
}

// The corporation side of the ledger: network slashes and exclusions, the corporation deposits and the bars of the
// genesis
export const sanctionUnit: ModuleUnit = {
  handlers: {
    'td/slash_trust_deposit': slashTrustDeposit,
    'td/set_corporation_exclusion': setCorporationExclusion,
  },
  seed: (appState) => [...seedTrustDeposits(appState), ...seedEcosystemBars(appState)],
}
