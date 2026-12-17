import { encoders } from '../../core/encode'
import type { EntityDef, FieldDef, RouteHook } from '../../core/types'
import { derived, modifiedField, stored } from '../_fields'
import { asNumber } from '../_values'
import { ecosystemLinks } from '../ec/entities'

export const ACCREDITATION_TYPE = 'ACCREDITATION'

// Block time of the latest set_accreditation_effective_until item; the Get derives `adjusted` from it and no item
// carries it
const adjusted: FieldDef = {
  name: 'adjusted',
  kind: 'item',
  sql: 'int8',
  nullable: true,
  encode: encoders.time('sub'),
  source: 'block time of the latest set_accreditation_effective_until, null when none',
}

// The entry's own service entry and its validator's (one hop), with their owners; the signer is added by the item writer
export const accreditationRoute: RouteHook = async (ctx, entry) => {
  const validatorId = asNumber(entry.fields.validator_accreditation_id)
  const validator =
    validatorId === null ? null : await ctx.store.get(ctx.trx, ACCREDITATION, validatorId, entry.validFrom)
  return ecosystemLinks(ctx, [asNumber(entry.fields.vs_id), asNumber(validator?.fields.vs_id)], entry.validFrom)
}

// AC-QRY-1 object. The key is the chain id; one version row per change. Times are whole seconds, integers are
// unsigned 64-bit and kept exact, `role` and `onboarding_state` are stored as their names. `participation`, the joins
// and every later-owned field are read time values. The DeletedMarker columns are the store's: `end_reason` is one of
// ACCREDITATION_END_REASONS and `deleted_at` is the block time, or `effective_until` for EXPIRED.
export const ACCREDITATION: EntityDef = {
  type: ACCREDITATION_TYPE,
  table: 'accreditation',
  key: { kind: 'chain_id', parts: ['id'], reusable: false },
  deletable: true,
  seeded: true,
  hidden: ['adjusted'],
  fields: [
    stored('id', 'int8', encoders.int64, { source: 'event accreditation_id; genesis id' }),
    stored('schema_id', 'int8', encoders.int64, { source: 'event schema_id' }),
    stored('role', 'text', encoders.text, { source: 'event role (AccreditationRole name); ECOSYSTEM for a root' }),
    stored('vs_id', 'int8', encoders.int64, { source: 'event vs_id' }),
    stored('created', 'int8', encoders.time('seconds'), { source: 'event now, whole seconds' }),
    stored('effective_from', 'int8', encoders.time('seconds'), {
      nullable: true,
      source: 'event effective_from, else the decoded message; null until the first validation',
    }),
    stored('effective_until', 'int8', encoders.time('seconds'), {
      nullable: true,
      source: 'event effective_until, else the decoded message truncated to seconds; null = no end',
    }),
    stored('validation_fees', 'numeric', encoders.int64, { source: 'decoded message, uint64' }),
    stored('issuance_fees', 'numeric', encoders.int64, { source: 'decoded message, uint64' }),
    stored('verification_fees', 'numeric', encoders.int64, { source: 'decoded message, uint64' }),
    stored('validator_accreditation_id', 'int8', encoders.int64, {
      nullable: true,
      source: 'event validator_accreditation_id; genesis "0" is null; null for a root',
    }),
    stored('onboarding_state', 'text', encoders.text, {
      source: 'PENDING or VALIDATED, stored as the name',
    }),
    stored('onboarding_exp', 'int8', encoders.time('seconds'), {
      nullable: true,
      source: 'event onboarding_exp of validate_onboarding; null when absent',
    }),
    stored('onboarding_last_state_change', 'int8', encoders.time('seconds'), { source: 'event now' }),
    stored('onboarding_fees', 'numeric', encoders.int64, { source: 'amount of the event coin; 0 after a validation' }),
    stored('onboarding_deposit', 'numeric', encoders.int64, {
      source: 'amount of the event coin; 0 after a validation',
    }),
    stored('onboarding_funding_account', 'text', encoders.text, {
      source: 'event onboarding_funding_account, "" when absent',
    }),
    stored('onboarding_summary_digest', 'text', encoders.text, {
      source: 'decoded message when not empty, "" when none',
    }),
    stored('issuance_fee_discount', 'numeric', encoders.dec18, {
      source: 'decoded message of the first validation; 0',
    }),
    stored('verification_fee_discount', 'numeric', encoders.dec18, {
      source: 'decoded message of the first validation; 0',
    }),
    stored('vua_reward_rate', 'numeric', encoders.dec18, {
      nullable: true,
      source: 'decoded message of start_onboarding; null = the td rate applies',
    }),
    modifiedField(),
    adjusted,
    derived('vid', 'vid of vs_id at the response block'),
    derived('corporation_id', 'owner of vs_id'),
    derived('ecosystem_id', 'ecosystem of schema_id'),
    derived('validator_vs_id', 'vs_id of the validator entry, its last state when deleted; null for a root'),
    derived('validator_corporation_id', 'owner of validator_vs_id; null for a root'),
    derived(
      'participation',
      'ParticipationSummary of (vs_id, schema_id, role) at the response block, live else latest deleted'
    ),
  ],
  route: accreditationRoute,
}
