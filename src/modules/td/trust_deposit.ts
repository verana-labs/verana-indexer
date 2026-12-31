import { encoders } from '../../core/encode'
import { type EntityDef, type Fields, type RouteHook } from '../../core/types'
import { derived, stored } from '../_fields'

export const TRUST_DEPOSIT_TYPE = 'TRUST_DEPOSIT'

// The deposit of a corporation as it is before its first change: the zero ledger
export const emptyTrustDepositFields = (corporationId: number): Fields => ({
  corporation_id: corporationId,
  tu: '0',
  fiat_cost: '0',
  unrepaid_slash: '0',
  unrepaid_fiat: '0',
  slash_count: 0,
  excluded: false,
})

// Every entry of the corporation
export const trustDepositRoute: RouteHook = (_ctx, entry) => ({
  vsIds: [],
  corporationIds: [Number(entry.fields.corporation_id)],
  corpAll: true,
  vidRefs: [],
  accounts: [],
  exchangeId: null,
  network: false,
})

// TD-QRY-1 object. The key is the corporation id, which is the entry id: a deposit is created by the first mint or by an
// exclusion and is never deleted. `tu` is net of the network debt; the participation deposits are not summed into it.
// The peg is the value in force at the response block, so `tu_peg_value` is read, although the registry calls it stored.
export const TRUST_DEPOSIT: EntityDef = {
  type: TRUST_DEPOSIT_TYPE,
  table: 'trust_deposit',
  key: { kind: 'chain_id', parts: ['corporation_id'], reusable: false },
  deletable: false,
  seeded: true,
  fields: [
    stored('corporation_id', 'int8', encoders.int64, { source: 'event corporation_id; genesis corporation_id' }),
    stored('tu', 'numeric', encoders.dec18, { source: 'ledger, 0 at creation; mint, slashes, repay' }),
    stored('fiat_cost', 'numeric', encoders.dec18, { source: 'ledger, 0 at creation' }),
    stored('unrepaid_slash', 'numeric', encoders.dec18, { source: 'ledger, 0 at creation; network slash, repay' }),
    stored('unrepaid_fiat', 'numeric', encoders.dec18, { source: 'ledger, 0 at creation' }),
    stored('slash_count', 'int4', encoders.int32, { source: 'network slashes, 0 at creation' }),
    stored('excluded', 'bool', encoders.bool, { source: 'set_corporation_exclusion, network slash exclude' }),
    derived('fiat_value', 'tu x tu_peg_value, rounded down to 18 digits'),
    derived('tu_peg_value', 'peg of the last block at or before the response block'),
    derived('barred', 'unrepaid_slash > 0 or excluded'),
    derived('last_slashed', 'time of the latest network slash'),
    derived('last_slashed_height', 'block of the latest network slash'),
    derived('last_repaid', 'time of the latest network-form repayment'),
    derived('last_repaid_height', 'block of the latest network-form repayment'),
    derived('participations', 'live participation deposits of the corporation'),
    derived('barred_participations', 'those of them that are barred'),
    derived('ecosystem_bars', 'live ecosystem bars of the corporation'),
    derived('repay_amount', 'unrepaid_fiat / P in base units, rounded up; null without an unrepaid slash'),
  ],
  route: trustDepositRoute,
}
