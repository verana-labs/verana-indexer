import type { Knex } from 'knex'

export async function up(knex: Knex): Promise<void> {
  await knex.raw(`
    CREATE TABLE group_proposal_messages (
      proposal_id text PRIMARY KEY,
      messages jsonb NOT NULL,
      submitted_height int8 NOT NULL
    )
  `)
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('DROP TABLE IF EXISTS group_proposal_messages')
}
