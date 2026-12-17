import type { Knex } from 'knex'
import { createEntityTables, dropEntityTables } from '../core/store/entity_table'
import { BARRED_SQL } from '../modules/td/barred'
import { TRUST_DEPOSIT } from '../modules/td/trust_deposit'

const LIVE = 'valid_to IS NULL'

export async function up(knex: Knex): Promise<void> {
  // The entry id is the corporation id (chain-id key, no key map). A deposit is never deleted, so every row is live while
  // it is the current version.
  await createEntityTables(knex, TRUST_DEPOSIT)
  // CO-QRY-2 `barred` and `excluded` filters, the count of barred deposits
  await knex.raw(
    `CREATE INDEX trust_deposit_v_live_barred_idx ON trust_deposit_v (entry_id) WHERE ${LIVE} AND ${BARRED_SQL}`
  )
  await knex.raw(
    `CREATE INDEX trust_deposit_v_live_excluded_idx ON trust_deposit_v (entry_id) WHERE ${LIVE} AND excluded`
  )
}

export async function down(knex: Knex): Promise<void> {
  await dropEntityTables(knex, TRUST_DEPOSIT)
}
