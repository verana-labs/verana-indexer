import type { Knex } from 'knex'

export async function up(knex: Knex): Promise<void> {
  await knex.raw('ALTER TABLE group_proposal_messages ADD COLUMN IF NOT EXISTS group_policy_address text')
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('ALTER TABLE group_proposal_messages DROP COLUMN IF EXISTS group_policy_address')
}
