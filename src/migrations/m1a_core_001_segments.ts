import type { Knex } from 'knex'

export async function up(knex: Knex): Promise<void> {
  await knex.raw(`
    CREATE TABLE segments (
      seq int4 PRIMARY KEY,
      chain_id text NOT NULL,
      kind text NOT NULL CHECK (kind IN ('FIRST', 'EXPORTED')),
      initial_height int8 NOT NULL,
      genesis_time_ns int8 NOT NULL,
      genesis_hash text,
      last_height int8,
      vpr_id text
    )
  `)
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('DROP TABLE IF EXISTS segments')
}
