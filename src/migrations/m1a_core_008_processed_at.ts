import type { Knex } from 'knex'

// Time of the last processed block, and the wall-clock time at which it was committed
export async function up(knex: Knex): Promise<void> {
  await knex.raw('ALTER TABLE indexer_state ADD COLUMN processed_time_ns int8')
  await knex.raw('ALTER TABLE indexer_state ADD COLUMN processed_at_ns int8')
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('ALTER TABLE indexer_state DROP COLUMN IF EXISTS processed_at_ns')
  await knex.raw('ALTER TABLE indexer_state DROP COLUMN IF EXISTS processed_time_ns')
}
