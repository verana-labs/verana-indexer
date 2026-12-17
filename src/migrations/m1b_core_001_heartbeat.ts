import type { Knex } from 'knex'

// Wall-clock time of the last sign of life of the applier
export async function up(knex: Knex): Promise<void> {
  await knex.raw('ALTER TABLE indexer_state ADD COLUMN heartbeat_at_ns int8')
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('ALTER TABLE indexer_state DROP COLUMN IF EXISTS heartbeat_at_ns')
}
