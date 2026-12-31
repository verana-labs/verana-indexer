import { encoders } from '../../core/encode'
import { type EntityDef, emptyRouting, type RouteHook } from '../../core/types'
import { derived, stored } from '../_fields'

export const VALIDATOR_TYPE = 'VALIDATOR'

// Network scope; the accounts of an item are the signer's alone
export const validatorRoute: RouteHook = () => ({ ...emptyRouting(), network: true })

// One entry per seat, from `add_validator` to the end of unbonding; a re-seat of the account opens a new entry.
// `deleted` is set when the seat ends (UNBONDED): lists pass `includeDeleted`, `status` is the state.
export const VALIDATOR: EntityDef = {
  type: VALIDATOR_TYPE,
  table: 'validator_seat',
  key: { kind: 'composite', parts: ['account'], reusable: true },
  deletable: true,
  fields: [
    stored('valoper', 'text', encoders.text, { source: 'the account bytes with the valoper prefix' }),
    stored('consensus_address', 'text', encoders.text, {
      nullable: true,
      source: 'pubkey of the decoded MsgAddValidator',
    }),
    stored('status', 'text', encoders.text, { source: 'SEATED, UNBONDING or UNBONDED' }),
    stored('jailed', 'bool', encoders.bool, { source: 'slash events with jailed, MsgUnjail' }),
    stored('tokens', 'jsonb', encoders.json, { source: 'tokens of add_validator in the staking bond denom, Coin' }),
    stored('added_at', 'time', encoders.time('sub'), { source: 'block time of add_validator; genesis time' }),
    stored('added_height', 'int8', encoders.int64, { source: 'block of add_validator; initial height' }),
    stored('add_proposal_id', 'int8', encoders.int64, {
      nullable: true,
      source: 'proposal that executed MsgAddValidator',
    }),
    stored('removed_at', 'time', encoders.time('sub'), { nullable: true, source: 'block time of remove_validator' }),
    stored('removed_height', 'int8', encoders.int64, { nullable: true, source: 'block of remove_validator' }),
    stored('removal', 'text', encoders.text, { nullable: true, source: 'COUNCIL or SELF, by the decoded message' }),
    stored('remove_proposal_id', 'int8', encoders.int64, {
      nullable: true,
      source: 'proposal that executed the removal',
    }),
    stored('unbonded_at', 'time', encoders.time('sub'), { nullable: true, source: 'block time of complete_unbonding' }),
    stored('unbonded_height', 'int8', encoders.int64, { nullable: true, source: 'block of complete_unbonding' }),
    derived('id', 'entry id of the seat'),
    derived('validator', 'ValidatorRef of the account'),
    derived('council_member', 'the account is a council member at the response block'),
  ],
  route: validatorRoute,
}
