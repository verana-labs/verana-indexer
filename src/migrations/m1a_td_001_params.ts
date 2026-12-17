import type { Knex } from 'knex'
import { createEntityTables, dropEntityTables } from '../core/store/entity_table'
import { TD_PARAMS_ENTITY } from '../modules/td/params'

export async function up(knex: Knex): Promise<void> {
  await createEntityTables(knex, TD_PARAMS_ENTITY)
}

export async function down(knex: Knex): Promise<void> {
  await dropEntityTables(knex, TD_PARAMS_ENTITY)
}
