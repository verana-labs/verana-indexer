import type { Knex } from 'knex'

// Policy address to group, and to the corporation or council the group anchors
export async function up(knex: Knex): Promise<void> {
  await knex.raw(`
    CREATE TABLE policy_map (
      policy_address text PRIMARY KEY,
      group_id int8 NOT NULL,
      corporation_id int8,
      council bool NOT NULL DEFAULT false,
      created_height int8 NOT NULL,
      anchored_height int8,
      CHECK (NOT (council AND corporation_id IS NOT NULL))
    )
  `)
  await knex.raw('CREATE INDEX policy_map_group_idx ON policy_map (group_id)')
  await knex.raw(
    'CREATE INDEX policy_map_corporation_idx ON policy_map (corporation_id) WHERE corporation_id IS NOT NULL'
  )
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('DROP TABLE IF EXISTS policy_map')
}
