import { encoders } from '../../core/encode'
import type { EntityDef, FieldDef, Handler } from '../../core/types'
import { messageChanges, paramsEntity, seedParams, writeParams } from '../_params/module_params'
import { durationNanos, type ParamDef, pendingRate, readField } from '../_params/param_values'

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

// The epoch length to the nanosecond: the served one is whole seconds, the node's epoch ends use the full value
export const EPOCH_LENGTH_NS = 'epoch_length_ns'

const EXACT_FIELD: FieldDef = {
  name: EPOCH_LENGTH_NS,
  kind: 'stored',
  sql: 'text',
  nullable: true,
  encode: encoders.text,
  source: 'genesis td.params.epoch_length, the decoded MsgUpdateParams',
}

export const TD_PARAMS_ENTITY: EntityDef = {
  ...paramsEntity('td', TD_PARAMS, [PENDING_FIELD, EXACT_FIELD]),
  hidden: [EPOCH_LENGTH_NS],
}

export function seedTdParams(appState: unknown) {
  const td = (appState as { td?: { params?: unknown; pending_tu_decay_rate?: string | null } } | null | undefined)?.td
  return seedParams(appState, 'td', TD_PARAMS, {
    [PENDING]: pendingRate(td?.pending_tu_decay_rate),
    [EPOCH_LENGTH_NS]: durationNanos(readField(td?.params, 'epoch_length')).toString(),
  })
}

// A named tu_decay_rate is the pending rate, not the rate in force; the pending rate is the event attribute
export const tdUpdateParams: Handler = async (ctx) => {
  const { changes, keys } = messageChanges(ctx, 'td', TD_PARAMS)
  if (keys === null || keys.includes(RATE)) {
    if (keys !== null) delete changes[RATE]
    changes[PENDING] = pendingRate(ctx.event.attrs[PENDING])
  }
  if ('epoch_length' in changes) {
    const value = ctx.batch.msg?.value as { params?: unknown } | null
    changes[EPOCH_LENGTH_NS] = durationNanos(readField(value?.params, 'epoch_length')).toString()
  }
  await writeParams(ctx, TD_PARAMS_ENTITY, 'td', changes)
}

// Params effect of a closed epoch: the pending rate becomes the rate in force
export const tdCloseEpochParams: Handler = async (ctx) => {
  const applied = ctx.event.attrs.applied_tu_decay_rate
  if (applied === undefined || applied === '') return
  await writeParams(ctx, TD_PARAMS_ENTITY, 'td', { [RATE]: pendingRate(applied), [PENDING]: null })
}
