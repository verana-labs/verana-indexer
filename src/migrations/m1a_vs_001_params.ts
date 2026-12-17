import type { Knex } from 'knex'
import { createEntityTables, dropEntityTables } from '../core/store/entity_table'
import { VS_PARAMS_ENTITY } from '../modules/vs/params'

export async function up(knex: Knex): Promise<void> {
  await createEntityTables(knex, VS_PARAMS_ENTITY)
}

export async function down(knex: Knex): Promise<void> {
  await dropEntityTables(knex, VS_PARAMS_ENTITY)
}
