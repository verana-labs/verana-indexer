import type { Knex } from 'knex'
import { createEntityTables, dropEntityTables } from '../core/store/entity_table'
import { AC_PARAMS_ENTITY } from '../modules/ac/params'

export async function up(knex: Knex): Promise<void> {
  await createEntityTables(knex, AC_PARAMS_ENTITY)
}

export async function down(knex: Knex): Promise<void> {
  await dropEntityTables(knex, AC_PARAMS_ENTITY)
}
