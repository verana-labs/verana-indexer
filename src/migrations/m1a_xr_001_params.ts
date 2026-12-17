import type { Knex } from 'knex'
import { createEntityTables, dropEntityTables } from '../core/store/entity_table'
import { XR_PARAMS_ENTITY } from '../modules/xr/params'

export async function up(knex: Knex): Promise<void> {
  await createEntityTables(knex, XR_PARAMS_ENTITY)
}

export async function down(knex: Knex): Promise<void> {
  await dropEntityTables(knex, XR_PARAMS_ENTITY)
}
