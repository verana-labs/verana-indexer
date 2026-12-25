import { fieldOf } from '../../core/encode'
import type { Fields, Handler } from '../../core/types'
import { applyEntryEvent } from '../td/entries'
import {
  changeAccreditation,
  coinAmount,
  endAccreditationByMessage,
  eventTime,
  idOfEvent,
  liveOf,
  msgFees,
  msgValue,
  nowOf,
  optionalEventTime,
} from './values'

const CLEARED_ESCROW: Fields = { onboarding_fees: '0', onboarding_deposit: '0', onboarding_funding_account: '' }

export const renewOnboarding: Handler = async (ctx) => {
  const current = await liveOf(ctx, idOfEvent(ctx))
  await changeAccreditation(ctx, current, {
    onboarding_state: 'PENDING',
    onboarding_last_state_change: nowOf(ctx),
    onboarding_fees: coinAmount(ctx, 'onboarding_fees'),
    onboarding_deposit: coinAmount(ctx, 'onboarding_deposit'),
    onboarding_funding_account: ctx.event.attrs.onboarding_funding_account ?? '',
  })
}

// The window comes from the event; the fees and discounts of the message only on a first validation
export const validateOnboarding: Handler = async (ctx) => {
  const current = await liveOf(ctx, idOfEvent(ctx))
  const value = msgValue(ctx)
  const digest = fieldOf(value, 'onboarding_summary_digest')
  const patch: Fields = {
    onboarding_state: 'VALIDATED',
    onboarding_last_state_change: nowOf(ctx),
    effective_from: eventTime(ctx, 'effective_from'),
    effective_until: optionalEventTime(ctx, 'effective_until'),
    onboarding_exp: optionalEventTime(ctx, 'onboarding_exp'),
    ...CLEARED_ESCROW,
  }
  if (typeof digest === 'string' && digest !== '') patch.onboarding_summary_digest = digest
  if (current.fields.effective_from === null) {
    Object.assign(patch, {
      validation_fees: msgFees(value, 'validation_fees'),
      issuance_fees: msgFees(value, 'issuance_fees'),
      verification_fees: msgFees(value, 'verification_fees'),
      issuance_fee_discount: msgFees(value, 'issuance_fee_discount'),
      verification_fee_discount: msgFees(value, 'verification_fee_discount'),
    })
  }
  await changeAccreditation(ctx, current, patch)
}

// `validated` returns the entry to VALIDATED; `deleted` ends it: WITHDRAWN before a first validation, EXPIRED for a
// renewal withdrawn past its end (`deleted_at` is that end)
export const withdrawOnboarding: Handler = async (ctx) => {
  const current = await liveOf(ctx, idOfEvent(ctx))
  const outcome = ctx.event.attrs.outcome
  if (outcome === 'validated') {
    await changeAccreditation(ctx, current, {
      onboarding_state: 'VALIDATED',
      onboarding_last_state_change: nowOf(ctx),
      ...CLEARED_ESCROW,
    })
    return
  }
  if (outcome !== 'deleted') throw new Error(`withdraw_onboarding_request: unknown outcome "${String(outcome)}"`)
  const first = current.fields.effective_from === null
  await endAccreditationByMessage(
    ctx,
    current,
    first ? 'WITHDRAWN' : 'EXPIRED',
    first ? ctx.block.timeNs : BigInt(current.fields.effective_until as bigint)
  )
  await applyEntryEvent(ctx)
}
