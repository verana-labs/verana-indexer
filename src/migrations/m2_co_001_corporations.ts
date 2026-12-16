import type { Knex } from 'knex'
import { createEntityTables, dropEntityTables } from '../core/store/entity_table'
import { CORPORATION, GOVERNANCE_FRAMEWORK_DOCUMENT, GOVERNANCE_FRAMEWORK_VERSION } from '../modules/co/entities'

export async function up(knex: Knex): Promise<void> {
  for (const def of [CORPORATION, GOVERNANCE_FRAMEWORK_VERSION, GOVERNANCE_FRAMEWORK_DOCUMENT]) {
    await createEntityTables(knex, def)
  }
  // CO-QRY-2 filters: policy_address, vs_id, modified_after
  await knex.raw('CREATE INDEX corporation_v_policy_idx ON corporation_v (policy_address)')
  await knex.raw('CREATE INDEX corporation_v_vs_idx ON corporation_v (vs_id)')
  await knex.raw('CREATE INDEX corporation_v_modified_idx ON corporation_v (modified)')
  await knex.raw(
    'CREATE INDEX governance_framework_version_v_corporation_idx ON governance_framework_version_v (corporation_id)'
  )
  await knex.raw('CREATE INDEX governance_framework_document_v_gfv_idx ON governance_framework_document_v (gfv_id)')
}

export async function down(knex: Knex): Promise<void> {
  for (const def of [GOVERNANCE_FRAMEWORK_DOCUMENT, GOVERNANCE_FRAMEWORK_VERSION, CORPORATION]) {
    await dropEntityTables(knex, def)
  }
}
