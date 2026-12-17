import type { Knex } from 'knex'

// fee and fee_payer come from the `tx` event (null payer when there is none); the declared payer keeps its own column
export async function up(knex: Knex): Promise<void> {
  await knex.raw('ALTER TABLE txs ALTER COLUMN fee_payer DROP NOT NULL')
  await knex.raw('ALTER TABLE txs ALTER COLUMN fee_payer DROP DEFAULT')
  await knex.raw("ALTER TABLE txs ADD COLUMN declared_fee_payer text NOT NULL DEFAULT ''")
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('ALTER TABLE txs DROP COLUMN IF EXISTS declared_fee_payer')
  await knex.raw("UPDATE txs SET fee_payer = '' WHERE fee_payer IS NULL")
  await knex.raw("ALTER TABLE txs ALTER COLUMN fee_payer SET DEFAULT ''")
  await knex.raw('ALTER TABLE txs ALTER COLUMN fee_payer SET NOT NULL')
}
