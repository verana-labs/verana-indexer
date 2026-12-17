import type { Knex } from 'knex'
import { createEntityTables, dropEntityTables } from '../core/store/entity_table'
import { EPOCH } from '../modules/td/epoch'
import { EPOCH_STATE_TABLE } from '../modules/td/epoch_state'

export async function up(knex: Knex): Promise<void> {
  // The td part of an epoch, keyed by the epoch number (its entry id). The ds part lives in its own table.
  await createEntityTables(knex, EPOCH)
  await knex.raw('CREATE INDEX epoch_v_closed_height_idx ON epoch_v (closed_height, entry_id)')

  // The td singletons by block (peg, gas price, epoch origin, last closed epoch): a row at the initial height of each
  // segment and at each block that closes epochs
  await knex.raw(`
    CREATE TABLE ${EPOCH_STATE_TABLE} (
      height int8 PRIMARY KEY,
      time_ns int8 NOT NULL,
      kind text NOT NULL,
      peg numeric NOT NULL,
      gas numeric NOT NULL,
      epoch_origin int8 NOT NULL,
      last_closed_epoch int8,
      peg_epoch int8,
      peg_height int8 NOT NULL,
      peg_time_ns int8 NOT NULL,
      CONSTRAINT ${EPOCH_STATE_TABLE}_kind_chk CHECK (kind IN ('GENESIS', 'CLOSE'))
    )
  `)
  await knex.raw(`CREATE INDEX ${EPOCH_STATE_TABLE}_time_idx ON ${EPOCH_STATE_TABLE} (time_ns, height)`)
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw(`DROP TABLE IF EXISTS ${EPOCH_STATE_TABLE}`)
  await dropEntityTables(knex, EPOCH)
}
