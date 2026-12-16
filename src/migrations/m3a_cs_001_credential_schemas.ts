import type { Knex } from 'knex'
import { createEntityTables, dropEntityTables } from '../core/store/entity_table'
import { CREDENTIAL_SCHEMA } from '../modules/cs/entities'

export async function up(knex: Knex): Promise<void> {
  await createEntityTables(knex, CREDENTIAL_SCHEMA)
  // CS-QRY-2 filters: ecosystem_id, archived, the enums, verifier_credential_schema_id, digest, ecs_kind, modified_after
  await knex.raw('CREATE INDEX credential_schema_v_ecosystem_idx ON credential_schema_v (ecosystem_id)')
  await knex.raw('CREATE INDEX credential_schema_v_archived_idx ON credential_schema_v (archived)')
  await knex.raw('CREATE INDEX credential_schema_v_digest_idx ON credential_schema_v (json_schema_digest_sri)')
  await knex.raw(
    'CREATE INDEX credential_schema_v_ecs_kind_idx ON credential_schema_v (ecs_kind) WHERE ecs_kind IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX credential_schema_v_verifier_ids_idx ON credential_schema_v USING gin (verifier_credential_schema_ids)'
  )
  await knex.raw('CREATE INDEX credential_schema_v_modified_idx ON credential_schema_v (modified)')

  // json_schema never changes: one row per schema, outside the version rows
  await knex.raw(`
    CREATE TABLE credential_schema_json (
      schema_id int8 PRIMARY KEY,
      json_schema text NOT NULL,
      created_height int8 NOT NULL
    )
  `)
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('DROP TABLE IF EXISTS credential_schema_json')
  await dropEntityTables(knex, CREDENTIAL_SCHEMA)
}
