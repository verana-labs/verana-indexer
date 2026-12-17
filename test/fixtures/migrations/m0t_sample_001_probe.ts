import type { Knex } from 'knex'

export async function up(knex: Knex): Promise<void> {
  await knex.schema.createTable('idx5_migration_probe', (table) => {
    table.bigInteger('id').primary()
  })
}

export async function down(knex: Knex): Promise<void> {
  await knex.schema.dropTableIfExists('idx5_migration_probe')
}
