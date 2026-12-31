import type { Knex } from 'knex'

// Creation fees, the reserved identifier, the exchange rate anchor, a corporation without an identifier, and the module
// parameters of the node's creation fees, delegation and limits.

const FEE_TABLES = ['corporation_v', 'governance_framework_document_v', 'credential_schema_v', 'digest_v']

const PARAM_TABLES: Record<string, string> = {
  co: 'corporation_creation_fee text NOT NULL',
  ec: 'ecosystem_creation_fee text NOT NULL',
  de: 'vs_account_fee_period text NOT NULL',
  di: 'digest_creation_fee text NOT NULL',
}

async function createParams(knex: Knex, module: string, column: string): Promise<void> {
  const versions = `module_params_${module}_v`
  const keys = `module_params_${module}_keys`
  await knex.raw(`
    CREATE TABLE ${versions} (
      entry_id int8 NOT NULL,
      valid_from int8 NOT NULL,
      valid_to int8,
      ${column},
      PRIMARY KEY (entry_id, valid_from)
    )
  `)
  await knex.raw(`CREATE INDEX ${versions}_cur_idx ON ${versions} (entry_id) WHERE valid_to IS NULL`)
  await knex.raw(`CREATE INDEX ${versions}_from_idx ON ${versions} (valid_from)`)
  await knex.raw(`
    CREATE TABLE ${keys} (
      key text NOT NULL,
      entry_id int8 PRIMARY KEY,
      live bool NOT NULL DEFAULT true,
      created_height int8,
      ended_height int8
    )
  `)
  await knex.raw(`CREATE UNIQUE INDEX ${keys}_live_idx ON ${keys} (key) WHERE live`)
  await knex.raw(`CREATE INDEX ${keys}_key_idx ON ${keys} (key, entry_id)`)
}

export async function up(knex: Knex): Promise<void> {
  await knex.raw('ALTER TABLE corporation_v ALTER COLUMN vs_id DROP NOT NULL')
  await knex.raw('ALTER TABLE ecosystem_v RENAME COLUMN deposit TO creation_fee')
  for (const table of FEE_TABLES) await knex.raw(`ALTER TABLE ${table} ADD COLUMN creation_fee jsonb`)
  await knex.raw('ALTER TABLE verifiable_service_v ADD COLUMN reserved_vid text')
  await knex.raw('ALTER TABLE exchange_rate_v ADD COLUMN anchor_rate numeric, ADD COLUMN anchor_epoch numeric')

  for (const [module, column] of Object.entries(PARAM_TABLES)) await createParams(knex, module, column)
  await knex.raw('ALTER TABLE module_params_cs_v ADD COLUMN credential_schema_creation_fee text NOT NULL')
  await knex.raw('ALTER TABLE module_params_gf_v ADD COLUMN gf_document_creation_fee text NOT NULL')
  await knex.raw(`
    ALTER TABLE module_params_vs_v
      DROP COLUMN vs_registration_deposit,
      DROP COLUMN ecosystem_creation_deposit,
      DROP COLUMN vs_account_fee_period,
      ADD COLUMN vs_creation_fee text NOT NULL,
      ADD COLUMN vs_max_published_credentials jsonb,
      ADD COLUMN vs_max_document_size jsonb
  `)
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw(`
    ALTER TABLE module_params_vs_v
      DROP COLUMN vs_creation_fee,
      DROP COLUMN vs_max_published_credentials,
      DROP COLUMN vs_max_document_size,
      ADD COLUMN vs_registration_deposit text NOT NULL DEFAULT '0',
      ADD COLUMN ecosystem_creation_deposit text NOT NULL DEFAULT '0',
      ADD COLUMN vs_account_fee_period text NOT NULL DEFAULT '0s'
  `)
  await knex.raw(`
    ALTER TABLE module_params_vs_v
      ALTER COLUMN vs_registration_deposit DROP DEFAULT,
      ALTER COLUMN ecosystem_creation_deposit DROP DEFAULT,
      ALTER COLUMN vs_account_fee_period DROP DEFAULT
  `)
  await knex.raw('ALTER TABLE module_params_gf_v DROP COLUMN gf_document_creation_fee')
  await knex.raw('ALTER TABLE module_params_cs_v DROP COLUMN credential_schema_creation_fee')
  for (const module of Object.keys(PARAM_TABLES))
    await knex.raw(`DROP TABLE IF EXISTS module_params_${module}_v, module_params_${module}_keys`)

  await knex.raw('ALTER TABLE exchange_rate_v DROP COLUMN anchor_rate, DROP COLUMN anchor_epoch')
  await knex.raw('ALTER TABLE verifiable_service_v DROP COLUMN reserved_vid')
  for (const table of FEE_TABLES) await knex.raw(`ALTER TABLE ${table} DROP COLUMN creation_fee`)
  await knex.raw('ALTER TABLE ecosystem_v RENAME COLUMN creation_fee TO deposit')
  await knex.raw('UPDATE corporation_v SET vs_id = 0 WHERE vs_id IS NULL')
  await knex.raw('ALTER TABLE corporation_v ALTER COLUMN vs_id SET NOT NULL')
}
