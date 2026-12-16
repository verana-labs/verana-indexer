import type { Knex } from 'knex'

// Events no handler consumed, for the closed-world audit; kind is LISTED (a module skips it) or OTHER (not a VPR module)
export async function up(knex: Knex): Promise<void> {
  await knex.raw(`
    CREATE TABLE event_skips (
      event_module text NOT NULL,
      event_type text NOT NULL,
      kind text NOT NULL CHECK (kind IN ('LISTED', 'OTHER')),
      count int8 NOT NULL,
      first_height int8 NOT NULL,
      last_height int8 NOT NULL,
      PRIMARY KEY (event_module, event_type, kind)
    )
  `)
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('DROP TABLE IF EXISTS event_skips')
}
