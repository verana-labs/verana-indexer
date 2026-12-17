import type { Knex } from 'knex'
import { createEntityTables, dropEntityTables } from '../core/store/entity_table'
import { CS_PARAMS_ENTITY } from '../modules/cs/params'

export async function up(knex: Knex): Promise<void> {
  await createEntityTables(knex, CS_PARAMS_ENTITY)
}

export async function down(knex: Knex): Promise<void> {
  await dropEntityTables(knex, CS_PARAMS_ENTITY)
}
