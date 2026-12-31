import type { Knex } from 'knex'

// A row written before this migration reads as a listed record whose Linked VPs have no key end

const KEY = 'url_digest, did, eval_from, COALESCE(schema_id, -1)'

export async function up(knex: Knex): Promise<void> {
  await knex.raw(`
    ALTER TABLE resolver_presented_vtjsc
      ADD COLUMN unlisted bool NOT NULL DEFAULT false,
      ADD COLUMN unlisted_schema_id int8,
      ADD COLUMN keys_end_ns int8
  `)
  await knex.raw('DROP INDEX resolver_presented_vtjsc_key')
  await knex.raw(
    `CREATE UNIQUE INDEX resolver_presented_vtjsc_key ON resolver_presented_vtjsc (${KEY}, unlisted, COALESCE(unlisted_schema_id, -1))`
  )
  await knex.raw('CREATE INDEX resolver_presented_vtjsc_schema_idx ON resolver_presented_vtjsc (schema_id)')
  await knex.raw(
    'CREATE INDEX resolver_presented_vtjsc_unlisted_idx ON resolver_presented_vtjsc (unlisted_schema_id) WHERE unlisted_schema_id IS NOT NULL'
  )
  await knex.raw(`
    CREATE TABLE resolver_conformance (
      identity_sha256 text NOT NULL,
      json_schema_sha256 text NOT NULL,
      ok bool NOT NULL,
      PRIMARY KEY (identity_sha256, json_schema_sha256)
    )
  `)
  // the credentials that named a schema before the block that created it
  await knex.raw('CREATE INDEX credential_schema_json_created_idx ON credential_schema_json (created_height)')
  await knex.raw(
    'CREATE INDEX did_credential_schema_idx ON did_credential (vtjsc_schema_id) WHERE vtjsc_schema_id IS NOT NULL'
  )
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('DROP INDEX did_credential_schema_idx')
  await knex.raw('DROP INDEX credential_schema_json_created_idx')
  await knex.raw('DROP TABLE resolver_conformance')
  await knex.raw('DROP INDEX resolver_presented_vtjsc_unlisted_idx')
  await knex.raw('DROP INDEX resolver_presented_vtjsc_schema_idx')
  await knex.raw('DROP INDEX resolver_presented_vtjsc_key')
  // one row per URL and schema again
  await knex.raw(`
    DELETE FROM resolver_presented_vtjsc a USING resolver_presented_vtjsc b
    WHERE a.ctid > b.ctid AND a.url_digest = b.url_digest AND a.did = b.did AND a.eval_from = b.eval_from
      AND a.schema_id IS NOT DISTINCT FROM b.schema_id
  `)
  await knex.raw(
    'ALTER TABLE resolver_presented_vtjsc DROP COLUMN unlisted, DROP COLUMN unlisted_schema_id, DROP COLUMN keys_end_ns'
  )
  await knex.raw(`CREATE UNIQUE INDEX resolver_presented_vtjsc_key ON resolver_presented_vtjsc (${KEY})`)
}
