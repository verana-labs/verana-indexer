import type { Knex } from 'knex'
import { createEntityTables, dropEntityTables } from '../core/store/entity_table'
import { EXCHANGE_RATE, EXCHANGE_RATE_AUTHORIZATION } from '../modules/xr/entities'

export async function up(knex: Knex): Promise<void> {
  await createEntityTables(knex, EXCHANGE_RATE)
  // XR-QRY-1/-2 filters: the pair, state, expires; the expiry source reads the earliest unfinished `expires`
  await knex.raw(
    'CREATE INDEX exchange_rate_v_pair_idx ON exchange_rate_v (base_asset_type, base_asset, quote_asset_type, quote_asset)'
  )
  await knex.raw('CREATE INDEX exchange_rate_v_state_idx ON exchange_rate_v (state)')
  await knex.raw('CREATE INDEX exchange_rate_v_due_idx ON exchange_rate_v (expires) WHERE valid_to IS NULL')

  await createEntityTables(knex, EXCHANGE_RATE_AUTHORIZATION)
  // XR-QRY-1 authorizations of a rate, XR-QRY-4 filters: xr_id, feeder, only_active (expiration), include_deleted
  await knex.raw('CREATE INDEX exchange_rate_authorization_v_xr_idx ON exchange_rate_authorization_v (xr_id)')
  await knex.raw('CREATE INDEX exchange_rate_authorization_v_feeder_idx ON exchange_rate_authorization_v (feeder)')
  await knex.raw(
    'CREATE INDEX exchange_rate_authorization_v_expiration_idx ON exchange_rate_authorization_v (expiration)'
  )
}

export async function down(knex: Knex): Promise<void> {
  await dropEntityTables(knex, EXCHANGE_RATE_AUTHORIZATION)
  await dropEntityTables(knex, EXCHANGE_RATE)
}
