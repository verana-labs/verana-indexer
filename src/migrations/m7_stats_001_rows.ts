import type { Knex } from 'knex'
import {
  cumulativeColumn,
  deltaColumn,
  GRANULARITIES,
  SCOPE_KINDS,
  STAT_METRIC_NAMES,
  STATS_TABLE,
} from '../modules/stats/metrics'

const list = (names: readonly string[]): string => names.map((n) => `'${n}'`).join(', ')

export async function up(knex: Knex): Promise<void> {
  const columns = STAT_METRIC_NAMES.flatMap((m) => [
    `${cumulativeColumn(m)} numeric(78, 0) NOT NULL DEFAULT 0`,
    `${deltaColumn(m)} numeric(78, 0) NOT NULL DEFAULT 0`,
  ])
  // One row per bucket of an entity that had a change in it. Counters are integers, trust units integers of 10^-18.
  // The entity id of the network is 0; `key_id` is the participation key an accreditation reads through.
  await knex.raw(`
    CREATE TABLE ${STATS_TABLE} (
      id int8 PRIMARY KEY,
      granularity text NOT NULL,
      bucket_ns int8 NOT NULL,
      entity_type text NOT NULL,
      entity_id int8 NOT NULL,
      key_id int8,
      first_height int8 NOT NULL,
      last_change_height int8 NOT NULL,
      ${columns.join(',\n      ')},
      CONSTRAINT ${STATS_TABLE}_granularity_chk CHECK (granularity IN (${list(GRANULARITIES)})),
      CONSTRAINT ${STATS_TABLE}_entity_type_chk CHECK (entity_type IN (${list(SCOPE_KINDS)})),
      CONSTRAINT ${STATS_TABLE}_heights_chk CHECK (first_height <= last_change_height),
      CONSTRAINT ${STATS_TABLE}_natural_key UNIQUE (granularity, entity_type, entity_id, bucket_ns)
    )
  `)
  // the ranking scan of one entity type over a window of buckets
  await knex.raw(
    `CREATE INDEX ${STATS_TABLE}_scan_idx ON ${STATS_TABLE} (entity_type, granularity, bucket_ns, entity_id) INCLUDE (${deltaColumn('issued')}, ${deltaColumn('verified')}, first_height, last_change_height)`
  )
  // the changes of one block, for the bucket writer
  await knex.raw('CREATE INDEX entity_metric_changes_height_idx ON entity_metric_changes (height)')
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('DROP INDEX IF EXISTS entity_metric_changes_height_idx')
  await knex.raw(`DROP TABLE IF EXISTS ${STATS_TABLE}`)
}
