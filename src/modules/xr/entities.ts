import { encoders } from '../../core/encode'
import { type EntityDef, networkRouting, type RouteHook } from '../../core/types'
import { derived, stored } from '../_fields'

export const EXCHANGE_RATE_TYPE = 'EXCHANGE_RATE'
export const EXCHANGE_RATE_AUTHORIZATION_TYPE = 'EXCHANGE_RATE_AUTHORIZATION'

// Network scope: no entry, no corporation; the signer is added by the item writer
export const xrRoute: RouteHook = () => networkRouting()

// XR-QRY-1/-2 object. `expired` and `usable` are evaluated at the response block time (and in items by their own rule);
// `last_feeder`, `created_at` and `created_height` are derived by the spec and kept as columns. `expired_marked_for`
// is the `expires` value whose expiry item was written, or was already past when the rate was seeded; it is not served.
export const EXCHANGE_RATE: EntityDef = {
  type: EXCHANGE_RATE_TYPE,
  table: 'exchange_rate',
  key: { kind: 'chain_id', parts: ['id'], reusable: false },
  deletable: false,
  hidden: ['created_at', 'created_height', 'expired_marked_for'],
  fields: [
    stored('id', 'int8', encoders.int64, { source: 'event xr_id' }),
    stored('base_asset_type', 'text', encoders.text, { source: 'decoded number as COIN or FIAT' }),
    stored('base_asset', 'text', encoders.text, { source: 'decoded base_asset' }),
    stored('quote_asset_type', 'text', encoders.text, { source: 'decoded number as COIN or FIAT' }),
    stored('quote_asset', 'text', encoders.text, { source: 'decoded quote_asset' }),
    stored('rate', 'numeric', encoders.text, { source: 'decoded rate of the create or the last update, uint64' }),
    stored('rate_scale', 'int4', encoders.int32, { source: 'decoded rate_scale' }),
    stored('anchor_rate', 'numeric', encoders.text, {
      nullable: true,
      source: 'rate of the create, then the anchor_rate of each update and rescale event, uint64',
    }),
    stored('anchor_epoch', 'numeric', encoders.text, {
      nullable: true,
      source: 'anchor_epoch of the create or last update event, uint64',
    }),
    stored('validity_duration', 'int8', encoders.duration, { source: 'decoded validity_duration, seconds' }),
    stored('expires', 'time', encoders.time('seconds'), { source: 'event expires of the create or the last update' }),
    stored('state', 'bool', encoders.bool, { source: 'false at creation; decoded state of set_exchange_rate_state' }),
    stored('updated', 'time', encoders.time('seconds'), { source: 'event updated of the create or the last update' }),
    stored('last_feeder', 'text', encoders.text, {
      nullable: true,
      source: 'signer of the last update_exchange_rate; null before one and for a genesis rate',
    }),
    stored('created_at', 'time', encoders.time('sub'), { source: 'block time of the creation; genesis time' }),
    stored('created_height', 'int8', encoders.int64, { source: 'block of the creation; initial height' }),
    stored('expired_marked_for', 'time', encoders.time('seconds'), {
      nullable: true,
      source: 'expires value whose expiry is done; not served',
    }),
    derived('expired', 'expires at or before the block time'),
    derived('usable', 'state and not expired'),
  ],
  route: xrRoute,
}

// One entry per row of a (xr_id, feeder) key: a grant over a live row ends it (REPLACED) and opens a new entry, the
// entry id is the `id` of the row. DeletedMarker columns are the store's, `end_reason` REVOKED, REPLACED or
// GENESIS_REMOVED.
export const EXCHANGE_RATE_AUTHORIZATION: EntityDef = {
  type: EXCHANGE_RATE_AUTHORIZATION_TYPE,
  table: 'exchange_rate_authorization',
  key: { kind: 'composite', parts: ['xr_id', 'feeder'], reusable: true },
  deletable: true,
  seeded: true,
  hidden: ['granted_at', 'granted_height', 'last_update_at', 'last_update_height'],
  fields: [
    stored('xr_id', 'int8', encoders.int64, { source: 'event xr_id' }),
    stored('feeder', 'text', encoders.text, { source: 'event feeder' }),
    stored('expiration', 'time', encoders.time('seconds'), { source: 'decoded expiration, whole seconds' }),
    stored('min_interval', 'int8', encoders.duration, { source: 'decoded min_interval seconds, absent is 0' }),
    stored('max_deviation_bps', 'int4', encoders.int32, { source: 'decoded max_deviation_bps, 0 = no bound' }),
    stored('granted_at', 'time', encoders.time('sub'), { source: 'block time of the grant; genesis time' }),
    stored('granted_height', 'int8', encoders.int64, { source: 'block of the grant; initial height' }),
    stored('last_update_at', 'time', encoders.time('sub'), {
      nullable: true,
      source: 'block time of the last update_exchange_rate of the feeder under this row',
    }),
    stored('last_update_height', 'int8', encoders.int64, {
      nullable: true,
      source: 'block of the last update_exchange_rate of the feeder under this row',
    }),
    derived('id', 'entry id of the row'),
    derived('expired', 'expiration at or before the block time'),
  ],
  route: xrRoute,
}
