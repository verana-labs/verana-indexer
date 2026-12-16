import type { Knex } from 'knex'

const DEFAULT_STEP = 1_000_000

// The partition step the tables are laid out with; the applier refuses to run with another one
export async function up(knex: Knex): Promise<void> {
  const step = Number(process.env.PARTITION_STEP || DEFAULT_STEP)
  if (!Number.isSafeInteger(step) || step <= 0)
    throw new RangeError(`invalid PARTITION_STEP ${process.env.PARTITION_STEP}`)
  await knex.raw('ALTER TABLE indexer_state ADD COLUMN partition_step int8')
  await knex.raw('UPDATE indexer_state SET partition_step = ?', [String(step)])
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('ALTER TABLE indexer_state DROP COLUMN IF EXISTS partition_step')
}
