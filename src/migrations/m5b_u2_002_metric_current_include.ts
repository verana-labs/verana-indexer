import type { Knex } from 'knex'

export async function up(knex: Knex): Promise<void> {
  // the head read of one value by key answers from the index alone
  await knex.raw(
    `ALTER TABLE entity_metric_current DROP CONSTRAINT entity_metric_current_pkey,
     ADD CONSTRAINT entity_metric_current_pkey PRIMARY KEY (kind, id, metric) INCLUDE (value)`
  )
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw(
    `ALTER TABLE entity_metric_current DROP CONSTRAINT entity_metric_current_pkey,
     ADD CONSTRAINT entity_metric_current_pkey PRIMARY KEY (kind, id, metric)`
  )
}
