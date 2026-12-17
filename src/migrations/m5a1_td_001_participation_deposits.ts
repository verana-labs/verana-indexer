import type { Knex } from 'knex'
import { createEntityTables, dropEntityTables } from '../core/store/entity_table'
import { PARTICIPATION_END_REASONS } from '../modules/ac/roles'
import { PARTICIPATION_TRUST_DEPOSIT } from '../modules/td/participation'

const LIVE = 'valid_to IS NULL AND deleted = false'
const list = (names: readonly string[]): string => names.map((n) => `'${n}'`).join(', ')

export async function up(knex: Knex): Promise<void> {
  await createEntityTables(knex, PARTICIPATION_TRUST_DEPOSIT)
  await knex.raw(
    `ALTER TABLE participation_trust_deposit_v ADD CONSTRAINT participation_trust_deposit_v_end_reason_chk CHECK (end_reason IS NULL OR end_reason IN (${list(PARTICIPATION_END_REASONS)}))`
  )
  await knex.raw(
    `ALTER TABLE participation_trust_deposit_v ADD CONSTRAINT participation_trust_deposit_v_role_chk CHECK (role IN ('ISSUER', 'VERIFIER', 'ISSUER_GRANTOR', 'VERIFIER_GRANTOR', 'ECOSYSTEM', 'HOLDER'))`
  )
  // TD-QRY-5 filters: vs_id (and so corporation_id and vid), schema_id (and ecosystem_id), role, has_accreditations,
  // excluded, barred, min_tu and max_tu. The key map serves the Get by (vs_id, schema_id, role).
  await knex.raw('CREATE INDEX participation_trust_deposit_v_vs_idx ON participation_trust_deposit_v (vs_id)')
  await knex.raw(
    'CREATE INDEX participation_trust_deposit_v_schema_role_idx ON participation_trust_deposit_v (schema_id, role)'
  )
  await knex.raw(
    `CREATE INDEX participation_trust_deposit_v_live_vs_idx ON participation_trust_deposit_v (vs_id, schema_id, role) WHERE ${LIVE}`
  )
  await knex.raw(
    `CREATE INDEX participation_trust_deposit_v_live_schema_idx ON participation_trust_deposit_v (schema_id, role, entry_id) INCLUDE (vs_id) WHERE ${LIVE}`
  )
  await knex.raw(
    `CREATE INDEX participation_trust_deposit_v_live_entryless_idx ON participation_trust_deposit_v (entry_id) WHERE ${LIVE} AND cardinality(accreditation_ids) = 0`
  )
  await knex.raw(
    `CREATE INDEX participation_trust_deposit_v_live_tu_idx ON participation_trust_deposit_v (tu, entry_id) WHERE ${LIVE}`
  )
  await knex.raw(
    `CREATE INDEX participation_trust_deposit_v_live_barred_idx ON participation_trust_deposit_v (entry_id) WHERE ${LIVE} AND (excluded OR unrepaid_slash > 0)`
  )
  await knex.raw(
    'CREATE INDEX participation_trust_deposit_v_entries_idx ON participation_trust_deposit_v USING gin (accreditation_ids)'
  )
}

export async function down(knex: Knex): Promise<void> {
  await dropEntityTables(knex, PARTICIPATION_TRUST_DEPOSIT)
}
