import type { Knex } from 'knex'
import { SHADOW_TABLE } from '../modules/ac/shadow'

export async function up(knex: Knex): Promise<void> {
  // the rows whose counted flag differs from the served `active`: the counter sync reads nothing else
  await knex.raw(
    `CREATE INDEX ${SHADOW_TABLE}_counted_diff_idx ON ${SHADOW_TABLE} (entry_id) WHERE counted IS DISTINCT FROM shadow_active`
  )
  // sort=tu of the head and the counter bounds: every key of one metric ordered by value
  await knex.raw('CREATE INDEX entity_metric_current_value_idx ON entity_metric_current (kind, metric, value, id)')
  // the same keys at a past block: the last row of each id
  await knex.raw('CREATE INDEX entity_metric_changes_scan_idx ON entity_metric_changes (kind, metric, id, height DESC)')
  // sort=tu of corporations at the head; a corporation with no deposit ranks as 0 and is not in it
  await knex.raw('CREATE INDEX trust_deposit_v_live_tu_idx ON trust_deposit_v (tu, entry_id) WHERE valid_to IS NULL')
  // pending_validations: the live pending entries of a validator
  await knex.raw(
    `CREATE INDEX accreditation_v_live_pending_validator_idx ON accreditation_v (validator_accreditation_id)
     WHERE valid_to IS NULL AND deleted = false AND onboarding_state = 'PENDING' AND validator_accreditation_id IS NOT NULL`
  )
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('DROP INDEX IF EXISTS accreditation_v_live_pending_validator_idx')
  await knex.raw('DROP INDEX IF EXISTS trust_deposit_v_live_tu_idx')
  await knex.raw('DROP INDEX IF EXISTS entity_metric_changes_scan_idx')
  await knex.raw('DROP INDEX IF EXISTS entity_metric_current_value_idx')
  await knex.raw(`DROP INDEX IF EXISTS ${SHADOW_TABLE}_counted_diff_idx`)
}
