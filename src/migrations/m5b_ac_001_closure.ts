import type { Knex } from 'knex'
import { CLOSURE_TABLE, completeClosure } from '../modules/ac/closure'

export async function up(knex: Knex): Promise<void> {
  // (entry, ancestor, depth) for every accreditation, deleted ancestors included, the entry itself excluded; depth 1 is
  // the validator
  await knex.raw(`
    CREATE TABLE ${CLOSURE_TABLE} (
      entry_id int8 NOT NULL,
      ancestor_id int8 NOT NULL,
      depth int4 NOT NULL CHECK (depth >= 1),
      PRIMARY KEY (entry_id, ancestor_id)
    )
  `)
  // descendants of an ancestor, and the ancestors of an entry nearest first
  await knex.raw(`CREATE INDEX ${CLOSURE_TABLE}_ancestor_idx ON ${CLOSURE_TABLE} (ancestor_id, entry_id)`)
  await knex.raw(`CREATE INDEX ${CLOSURE_TABLE}_depth_idx ON ${CLOSURE_TABLE} (entry_id, depth)`)
  // a database that already holds entries gets their rows
  await completeClosure(knex)
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw(`DROP TABLE IF EXISTS ${CLOSURE_TABLE}`)
}
