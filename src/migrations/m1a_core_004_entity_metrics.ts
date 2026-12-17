import type { Knex } from 'knex'

export async function up(knex: Knex): Promise<void> {
  await knex.raw(`
    CREATE TABLE entity_metric_changes (
      kind text NOT NULL,
      id int8 NOT NULL,
      metric text NOT NULL,
      height int8 NOT NULL,
      value numeric(78, 0) NOT NULL,
      PRIMARY KEY (kind, id, metric, height)
    )
  `)
  await knex.raw(`
    CREATE TABLE entity_metric_current (
      kind text NOT NULL,
      id int8 NOT NULL,
      metric text NOT NULL,
      value numeric(78, 0) NOT NULL,
      PRIMARY KEY (kind, id, metric)
    )
  `)
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('DROP TABLE IF EXISTS entity_metric_current')
  await knex.raw('DROP TABLE IF EXISTS entity_metric_changes')
}
