import { encoders } from '../../core/encode'
import type { FieldDef, Handler } from '../../core/types'
import { messageChanges, paramsEntity, seedParams, writeParams } from '../_params/module_params'
import { type ParamDef, pendingRate } from '../_params/param_values'

export const TD_PARAMS: ParamDef[] = [
  { name: 'trust_deposit_rate', type: 'dec' },
  { name: 'main_fiat_currency', type: 'string' },
  { name: 'tu_peg_value_genesis', type: 'dec' },
  { name: 'tu_decay_rate', type: 'dec' },
  { name: 'epoch_length', type: 'duration' },
  { name: 'vua_reward_rate', type: 'dec' },
  { name: 'vna_total_supply', type: 'uint64' },
  { name: 'network_gas_price', type: 'dec' },
  { name: 'max_gas_per_msg_type', type: 'max_gas' },
]

const PENDING = 'pending_tu_decay_rate'
const RATE = 'tu_decay_rate'

const PENDING_FIELD: FieldDef = {
  name: PENDING,
  kind: 'stored',
  sql: 'text',
  nullable: true,
  encode: encoders.dec18,
  source: 'genesis td.pending_tu_decay_rate, the update event attribute, close_epoch applied_tu_decay_rate',
}

export const TD_PARAMS_ENTITY = paramsEntity('td', TD_PARAMS, [PENDING_FIELD])

export function seedTdParams(appState: unknown) {
  const td = (appState as { td?: { pending_tu_decay_rate?: string | null } } | null | undefined)?.td
  return seedParams(appState, 'td', TD_PARAMS, { [PENDING]: pendingRate(td?.pending_tu_decay_rate) })
}

// A named tu_decay_rate is the pending rate, not the rate in force; the pending rate is the event attribute
export const tdUpdateParams: Handler = async (ctx) => {
  const { changes, keys } = messageChanges(ctx, 'td', TD_PARAMS)
  if (keys === null || keys.includes(RATE)) {
    if (keys !== null) delete changes[RATE]
    changes[PENDING] = pendingRate(ctx.event.attrs[PENDING])
  }
  await writeParams(ctx, TD_PARAMS_ENTITY, 'td', changes)
}

// Params effect of a closed epoch: the pending rate becomes the rate in force
export const tdCloseEpochParams: Handler = async (ctx) => {
  const applied = ctx.event.attrs.applied_tu_decay_rate
  if (applied === undefined || applied === '') return
  await writeParams(ctx, TD_PARAMS_ENTITY, 'td', { [RATE]: pendingRate(applied), [PENDING]: null })
}
