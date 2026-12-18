import type { Knex } from 'knex'
import { createEntityTables, dropEntityTables } from '../core/store/entity_table'
import { EPOCH_PAYOUT } from '../modules/ds/epoch_payout'
import { VALIDATOR_PAYOUT_TABLE } from '../modules/ds/validator_payout'

export async function up(knex: Knex): Promise<void> {
  // The ds part of an epoch, keyed by the epoch number (its entry id); DS-QRY-2 joins it to the td row at read time
  await createEntityTables(knex, EPOCH_PAYOUT)

  // One row per pay_validator event, ids in processing order (DS-QRY-3). Amounts are bare uvna integers.
  await knex.raw(`
    CREATE TABLE ${VALIDATOR_PAYOUT_TABLE} (
      id int8 PRIMARY KEY,
      epoch int8 NOT NULL,
      height int8 NOT NULL,
      time_ns int8 NOT NULL,
      validator text NOT NULL,
      signed_blocks int8 NOT NULL,
      member_blocks int8 NOT NULL,
      seat_delay_blocks int8 NOT NULL DEFAULT 0,
      validator_payout numeric NOT NULL,
      payout_error text
    )
  `)
  await knex.raw(`CREATE INDEX ${VALIDATOR_PAYOUT_TABLE}_epoch_idx ON ${VALIDATOR_PAYOUT_TABLE} (epoch, id)`)
  await knex.raw(`CREATE INDEX ${VALIDATOR_PAYOUT_TABLE}_validator_idx ON ${VALIDATOR_PAYOUT_TABLE} (validator, id)`)
  await knex.raw(`CREATE INDEX ${VALIDATOR_PAYOUT_TABLE}_height_idx ON ${VALIDATOR_PAYOUT_TABLE} (height)`)
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw(`DROP TABLE IF EXISTS ${VALIDATOR_PAYOUT_TABLE}`)
  await dropEntityTables(knex, EPOCH_PAYOUT)
}
