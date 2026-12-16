import type { Knex } from 'knex'
import { createEntityTables, dropEntityTables } from '../core/store/entity_table'
import { VALIDATOR } from '../modules/poa/entities'

export async function up(knex: Knex): Promise<void> {
  await createEntityTables(knex, VALIDATOR)
  // COUNCIL-QRY-2 filters: status, jailed; the staking and slashing events find the seat by valoper or consensus address
  await knex.raw('CREATE INDEX validator_seat_v_status_idx ON validator_seat_v (status)')
  await knex.raw('CREATE INDEX validator_seat_v_valoper_idx ON validator_seat_v (valoper)')
  await knex.raw('CREATE INDEX validator_seat_v_consensus_idx ON validator_seat_v (consensus_address)')

  await knex.raw(`
    CREATE TABLE validator_keys (
      consensus_address text PRIMARY KEY,
      account text NOT NULL,
      valoper text NOT NULL,
      created_height int8 NOT NULL
    )
  `)
  await knex.raw('CREATE INDEX validator_keys_account_idx ON validator_keys (account)')
  await knex.raw('CREATE INDEX validator_keys_valoper_idx ON validator_keys (valoper)')

  await knex.raw('CREATE TABLE poa_settings (key text PRIMARY KEY, value text NOT NULL)')
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('DROP TABLE IF EXISTS poa_settings')
  await knex.raw('DROP TABLE IF EXISTS validator_keys')
  await dropEntityTables(knex, VALIDATOR)
}
