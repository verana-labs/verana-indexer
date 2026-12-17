import type { Knex } from 'knex'
import { createEntityTables, dropEntityTables } from '../core/store/entity_table'
import { ECOSYSTEM_ACCEPTANCE, LANGUAGE_KEY_SQL, NETWORK_GOVERNANCE } from '../modules/gf/entities'

const GENESIS_SECONDS = `(SELECT genesis_time_ns - genesis_time_ns % 1000000000 FROM segments ORDER BY seq LIMIT 1)`

export async function up(knex: Knex): Promise<void> {
  // Rows seeded from a first genesis without times take the genesis time, as the node does
  await knex.raw(`
    UPDATE governance_framework_version_v SET active_since = ${GENESIS_SECONDS}
    WHERE created IS NULL AND active_since IS NULL AND corporation_id IS NOT NULL AND version = 1
  `)
  await knex.raw(`UPDATE governance_framework_version_v SET created = ${GENESIS_SECONDS} WHERE created IS NULL`)
  await knex.raw(`UPDATE governance_framework_document_v SET created = ${GENESIS_SECONDS} WHERE created IS NULL`)
  await knex.raw('ALTER TABLE governance_framework_version_v ALTER COLUMN created SET NOT NULL')
  await knex.raw('ALTER TABLE governance_framework_document_v ALTER COLUMN created SET NOT NULL')
  await knex.raw('ALTER TABLE governance_framework_document_v ADD COLUMN IF NOT EXISTS modified int8')
  // Documents are keyed and ordered by the language folded to ASCII lower case, bytewise as the node orders them
  await knex.raw(
    `ALTER TABLE governance_framework_document_v ADD COLUMN IF NOT EXISTS language_key text COLLATE "C" GENERATED ALWAYS AS (${LANGUAGE_KEY_SQL}) STORED`
  )

  // Version of an owner, documents of a version in language order
  await knex.raw(
    'CREATE INDEX governance_framework_version_v_ecosystem_idx ON governance_framework_version_v (ecosystem_id, version) WHERE ecosystem_id IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX governance_framework_version_v_owner_idx ON governance_framework_version_v (corporation_id, version) WHERE corporation_id IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX governance_framework_document_v_language_idx ON governance_framework_document_v (gfv_id, language_key, entry_id)'
  )

  await createEntityTables(knex, ECOSYSTEM_ACCEPTANCE)
  await createEntityTables(knex, NETWORK_GOVERNANCE)
  // Acceptances of an ecosystem and of a corporation
  await knex.raw('CREATE INDEX ecosystem_acceptance_v_ecosystem_idx ON ecosystem_acceptance_v (ecosystem_id, version)')
  await knex.raw('CREATE INDEX ecosystem_acceptance_v_corporation_idx ON ecosystem_acceptance_v (corporation_id)')

  // Acceptance history: items of an ecosystem or corporation part of the key, with the version an item names
  await knex.raw(`
    CREATE INDEX activity_items_acceptance_ecosystem_idx ON activity_items ((split_part(entity_key, '/', 1)), id)
    WHERE entity_type = 'ECOSYSTEM_ACCEPTANCE'
  `)
  await knex.raw(`
    CREATE INDEX activity_items_acceptance_version_idx
    ON activity_items ((split_part(entity_key, '/', 1)), (COALESCE(changes->>'version', attributes->>'version')), id)
    WHERE entity_type = 'ECOSYSTEM_ACCEPTANCE'
  `)
  await knex.raw(`
    CREATE INDEX activity_items_acceptance_corporation_idx ON activity_items ((split_part(entity_key, '/', 2)), id)
    WHERE entity_type = 'ECOSYSTEM_ACCEPTANCE'
  `)
  await knex.raw(`
    CREATE INDEX activity_items_network_acceptance_idx ON activity_items (entity_key, id)
    WHERE entity_type = 'CORPORATION' AND changes \\? 'accepted_ngf_version'
  `)
  await knex.raw(`
    CREATE INDEX activity_items_network_acceptance_id_idx ON activity_items (id)
    WHERE entity_type = 'CORPORATION' AND changes \\? 'accepted_ngf_version'
  `)
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('DROP INDEX IF EXISTS activity_items_network_acceptance_id_idx')
  await knex.raw('DROP INDEX IF EXISTS activity_items_network_acceptance_idx')
  await knex.raw('DROP INDEX IF EXISTS activity_items_acceptance_corporation_idx')
  await knex.raw('DROP INDEX IF EXISTS activity_items_acceptance_version_idx')
  await knex.raw('DROP INDEX IF EXISTS activity_items_acceptance_ecosystem_idx')
  await dropEntityTables(knex, NETWORK_GOVERNANCE)
  await dropEntityTables(knex, ECOSYSTEM_ACCEPTANCE)
  await knex.raw('DROP INDEX IF EXISTS governance_framework_document_v_language_idx')
  await knex.raw('DROP INDEX IF EXISTS governance_framework_version_v_owner_idx')
  await knex.raw('DROP INDEX IF EXISTS governance_framework_version_v_ecosystem_idx')
  await knex.raw('ALTER TABLE governance_framework_document_v DROP COLUMN IF EXISTS language_key')
}
