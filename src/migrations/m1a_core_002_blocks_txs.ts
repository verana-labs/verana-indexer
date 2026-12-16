import type { Knex } from 'knex'

// Partitions are created by the applier (ensureBlockPartitions) inside its transaction
export async function up(knex: Knex): Promise<void> {
  await knex.raw(`
    CREATE TABLE blocks (
      height int8 NOT NULL,
      time_ns int8 NOT NULL,
      hash text NOT NULL,
      tx_count int4 NOT NULL,
      segment int4 NOT NULL,
      PRIMARY KEY (height)
    ) PARTITION BY RANGE (height)
  `)
  await knex.raw(`
    CREATE TABLE txs (
      height int8 NOT NULL,
      idx int4 NOT NULL,
      hash text NOT NULL,
      code int4 NOT NULL,
      codespace text NOT NULL DEFAULT '',
      gas_wanted int8 NOT NULL DEFAULT 0,
      gas_used int8 NOT NULL DEFAULT 0,
      fee jsonb NOT NULL DEFAULT '[]'::jsonb,
      fee_payer text NOT NULL DEFAULT '',
      fee_granter text NOT NULL DEFAULT '',
      PRIMARY KEY (height, idx)
    ) PARTITION BY RANGE (height)
  `)
  await knex.raw('CREATE INDEX txs_hash_idx ON txs (hash)')
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('DROP TABLE IF EXISTS txs')
  await knex.raw('DROP TABLE IF EXISTS blocks')
}
