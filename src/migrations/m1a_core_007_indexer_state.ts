import type { Knex } from 'knex'

export async function up(knex: Knex): Promise<void> {
  await knex.raw(`
    CREATE TABLE indexer_state (
      id int2 PRIMARY KEY DEFAULT 1 CHECK (id = 1),
      chain_applied_height int8 NOT NULL DEFAULT 0,
      processed_height int8 NOT NULL DEFAULT 0,
      history_complete bool NOT NULL DEFAULT false,
      vpr_id text,
      is_running bool NOT NULL DEFAULT false,
      is_crawling bool NOT NULL DEFAULT false,
      stopped_at int8,
      stopped_reason text,
      last_error jsonb,
      material_from_height int8
    )
  `)
  await knex.raw('INSERT INTO indexer_state (id) VALUES (1)')
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('DROP TABLE IF EXISTS indexer_state')
}
