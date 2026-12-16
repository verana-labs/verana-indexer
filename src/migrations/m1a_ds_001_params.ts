import type { Knex } from 'knex'
import { createEntityTables, dropEntityTables } from '../core/store/entity_table'
import { DS_PARAMS_ENTITY } from '../modules/ds/params'

export async function up(knex: Knex): Promise<void> {
  await createEntityTables(knex, DS_PARAMS_ENTITY)
}

export async function down(knex: Knex): Promise<void> {
  await dropEntityTables(knex, DS_PARAMS_ENTITY)
}
