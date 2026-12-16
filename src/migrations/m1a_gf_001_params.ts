import type { Knex } from 'knex'
import { createEntityTables, dropEntityTables } from '../core/store/entity_table'
import { GF_PARAMS_ENTITY } from '../modules/gf/params'

export async function up(knex: Knex): Promise<void> {
  await createEntityTables(knex, GF_PARAMS_ENTITY)
}

export async function down(knex: Knex): Promise<void> {
  await dropEntityTables(knex, GF_PARAMS_ENTITY)
}
