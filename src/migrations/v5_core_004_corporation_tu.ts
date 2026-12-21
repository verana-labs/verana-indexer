import type { Knex } from 'knex'

// The tu of every live corporation at the head, 0 for one with no trust deposit, in the order List Corporations sorts by
// it. The applier keeps it; a read at a past block does not use it.

export async function up(knex: Knex): Promise<void> {
  await knex.raw(`
    CREATE TABLE corporation_tu (
      entry_id int8 PRIMARY KEY,
      tu numeric NOT NULL
    )
  `)
  await knex.raw(`
    INSERT INTO corporation_tu (entry_id, tu)
    SELECT c.entry_id, COALESCE(t.tu, 0)
    FROM corporation_v c
    LEFT JOIN trust_deposit_v t ON t.entry_id = c.entry_id AND t.valid_to IS NULL
    WHERE c.valid_to IS NULL
  `)
  await knex.raw('CREATE INDEX corporation_tu_tu_idx ON corporation_tu (tu, entry_id)')
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('DROP TABLE IF EXISTS corporation_tu CASCADE')
}
