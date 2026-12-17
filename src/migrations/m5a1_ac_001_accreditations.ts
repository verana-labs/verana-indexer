import type { Knex } from 'knex'
import { createEntityTables, dropEntityTables } from '../core/store/entity_table'
import { ACCREDITATION } from '../modules/ac/entities'
import { ACCREDITATION_END_REASONS } from '../modules/ac/roles'

const LIVE = 'valid_to IS NULL AND deleted = false'
const list = (names: readonly string[]): string => names.map((n) => `'${n}'`).join(', ')

export async function up(knex: Knex): Promise<void> {
  await createEntityTables(knex, ACCREDITATION)
  await knex.raw(
    `ALTER TABLE accreditation_v ADD CONSTRAINT accreditation_v_end_reason_chk CHECK (end_reason IS NULL OR end_reason IN (${list(ACCREDITATION_END_REASONS)}))`
  )
  await knex.raw(
    `ALTER TABLE accreditation_v ADD CONSTRAINT accreditation_v_onboarding_state_chk CHECK (onboarding_state IN ('PENDING', 'VALIDATED'))`
  )
  // AC-QRY-2 filters: vs_id (and so corporation_id and vid), schema_id (and ecosystem_id), role, onboarding_state,
  // validator_accreditation_id (and validator_corporation_id), the window bounds, created and modified
  await knex.raw('CREATE INDEX accreditation_v_vs_idx ON accreditation_v (vs_id)')
  await knex.raw('CREATE INDEX accreditation_v_schema_role_idx ON accreditation_v (schema_id, role)')
  await knex.raw(
    'CREATE INDEX accreditation_v_validator_idx ON accreditation_v (validator_accreditation_id) WHERE validator_accreditation_id IS NOT NULL'
  )
  await knex.raw(`CREATE INDEX accreditation_v_live_vs_idx ON accreditation_v (vs_id, schema_id, role) WHERE ${LIVE}`)
  await knex.raw(
    `CREATE INDEX accreditation_v_live_schema_idx ON accreditation_v (schema_id, role, entry_id) INCLUDE (vs_id) WHERE ${LIVE}`
  )
  await knex.raw(
    `CREATE INDEX accreditation_v_live_state_idx ON accreditation_v (onboarding_state, entry_id) WHERE ${LIVE}`
  )
  await knex.raw(
    `CREATE INDEX accreditation_v_live_validator_idx ON accreditation_v (validator_accreditation_id, role) WHERE ${LIVE} AND validator_accreditation_id IS NOT NULL`
  )
  await knex.raw(
    `CREATE INDEX accreditation_v_live_window_idx ON accreditation_v (effective_from, effective_until) WHERE ${LIVE}`
  )
  // The expiry tick: VALIDATED entries with an end, oldest end first then id, as the sweep takes them (rule 1)
  await knex.raw(
    `CREATE INDEX accreditation_v_due_idx ON accreditation_v (effective_until, entry_id) WHERE ${LIVE} AND onboarding_state = 'VALIDATED' AND effective_until IS NOT NULL`
  )
  // Ended entries by the block that ended them, for the counters and the sweep backlog
  await knex.raw(
    'CREATE INDEX accreditation_v_deleted_idx ON accreditation_v (deleted_height, entry_id) WHERE valid_to IS NULL AND deleted'
  )
  await knex.raw('CREATE INDEX accreditation_v_created_idx ON accreditation_v (created)')
  await knex.raw('CREATE INDEX accreditation_v_modified_idx ON accreditation_v (modified)')
}

export async function down(knex: Knex): Promise<void> {
  await dropEntityTables(knex, ACCREDITATION)
}
