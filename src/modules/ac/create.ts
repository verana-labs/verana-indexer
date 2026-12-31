import { fieldOf, nullableId } from '../../core/encode'
import type { Fields, Handler, HandlerCtx } from '../../core/types'
import { requiredId } from '../_attrs'
import { syncRootAccreditations } from '../cs/roots'
import { applyEntryEvent } from '../td/entries'
import {
  coinAmount,
  createAccreditation,
  idOfEvent,
  messageTime,
  msgDecimal,
  msgFees,
  msgValue,
  nowOf,
  optionalEventTime,
  roleOfEvent,
} from './values'

const ZERO_DISCOUNT = '0'

const validated = (ctx: HandlerCtx, role: string, now: bigint): Fields => ({
  id: idOfEvent(ctx),
  schema_id: requiredId(ctx.event, 'schema_id'),
  role,
  vs_id: requiredId(ctx.event, 'vs_id'),
  created: now,
  onboarding_state: 'VALIDATED',
  onboarding_exp: null,
  onboarding_last_state_change: now,
  onboarding_fees: '0',
  onboarding_deposit: '0',
  onboarding_funding_account: '',
  onboarding_summary_digest: '',
  issuance_fee_discount: ZERO_DISCOUNT,
  verification_fee_discount: ZERO_DISCOUNT,
  vua_reward_rate: null,
})

// The window of an entry created validated: `effective_from` is the event's when the node defaulted it
function window(ctx: HandlerCtx, value: unknown): Fields {
  const from = optionalEventTime(ctx, 'effective_from') ?? messageTime(fieldOf(value, 'effective_from'))
  if (from === null) throw new Error(`${ctx.event.type}: the entry has no effective_from`)
  return { effective_from: from, effective_until: messageTime(fieldOf(value, 'effective_until')) }
}

export const createRoot: Handler = async (ctx) => {
  const value = msgValue(ctx)
  const fields: Fields = {
    ...validated(ctx, 'ECOSYSTEM', nowOf(ctx)),
    ...window(ctx, value),
    validation_fees: msgFees(value, 'validation_fees'),
    issuance_fees: msgFees(value, 'issuance_fees'),
    verification_fees: msgFees(value, 'verification_fees'),
    validator_accreditation_id: null,
  }
  await createAccreditation(ctx, fields)
  await applyEntryEvent(ctx)
  await syncRootAccreditations(ctx)
}

export const selfCreate: Handler = async (ctx) => {
  const value = msgValue(ctx)
  const role = roleOfEvent(ctx)
  const issuer = role === 'ISSUER'
  const fields: Fields = {
    ...validated(ctx, role, nowOf(ctx)),
    ...window(ctx, value),
    validation_fees: issuer ? msgFees(value, 'validation_fees') : '0',
    issuance_fees: '0',
    verification_fees: issuer ? msgFees(value, 'verification_fees') : '0',
    validator_accreditation_id: nullableId(ctx.event.attrs.validator_accreditation_id),
  }
  await createAccreditation(ctx, fields)
  await applyEntryEvent(ctx)
}

export const startOnboarding: Handler = async (ctx) => {
  const value = msgValue(ctx)
  const now = nowOf(ctx)
  const fields: Fields = {
    id: idOfEvent(ctx),
    schema_id: requiredId(ctx.event, 'schema_id'),
    role: roleOfEvent(ctx),
    vs_id: requiredId(ctx.event, 'vs_id'),
    created: now,
    effective_from: null,
    effective_until: null,
    validation_fees: msgFees(value, 'validation_fees'),
    issuance_fees: msgFees(value, 'issuance_fees'),
    verification_fees: msgFees(value, 'verification_fees'),
    validator_accreditation_id: nullableId(ctx.event.attrs.validator_accreditation_id),
    onboarding_state: 'PENDING',
    onboarding_exp: null,
    onboarding_last_state_change: now,
    onboarding_fees: coinAmount(ctx, 'onboarding_fees'),
    onboarding_deposit: coinAmount(ctx, 'onboarding_deposit'),
    onboarding_funding_account: ctx.event.attrs.onboarding_funding_account ?? '',
    onboarding_summary_digest: '',
    issuance_fee_discount: ZERO_DISCOUNT,
    verification_fee_discount: ZERO_DISCOUNT,
    vua_reward_rate: msgDecimal(value, 'vua_reward_rate'),
  }
  await createAccreditation(ctx, fields)
  await applyEntryEvent(ctx)
}
