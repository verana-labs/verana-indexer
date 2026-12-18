import type { Knex } from 'knex'
import { PARTICIPATION_KEY_TABLE } from '../modules/_stats/participation_key'

export async function up(knex: Knex): Promise<void> {
  // A stable number for each participation key (vs_id, schema_id, role), the id of its metrics in the log: a deposit that
  // ends and is created again keeps it, so the key's history runs across generations
  await knex.raw(`
    CREATE TABLE ${PARTICIPATION_KEY_TABLE} (
      id int8 PRIMARY KEY,
      vs_id int8 NOT NULL,
      schema_id int8 NOT NULL,
      role text NOT NULL,
      UNIQUE (vs_id, schema_id, role)
    )
  `)
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw(`DROP TABLE IF EXISTS ${PARTICIPATION_KEY_TABLE}`)
}
