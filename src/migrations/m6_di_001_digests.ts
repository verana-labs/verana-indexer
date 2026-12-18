import type { Knex } from 'knex'
import { createEntityTables, dropEntityTables } from '../core/store/entity_table'
import { DIGEST, DIGEST_END_REASONS, DIGEST_SOURCES } from '../modules/di/entities'

const LIVE = 'valid_to IS NULL AND deleted = false'
const list = (names: readonly string[]): string => names.map((n) => `'${n}'`).join(', ')

export async function up(knex: Knex): Promise<void> {
  await createEntityTables(knex, DIGEST)
  await knex.raw(
    `ALTER TABLE digest_v ADD CONSTRAINT digest_v_end_reason_chk CHECK (end_reason IS NULL OR end_reason IN (${list(DIGEST_END_REASONS)}))`
  )
  await knex.raw(`ALTER TABLE digest_v ADD CONSTRAINT digest_v_source_chk CHECK (source IN (${list(DIGEST_SOURCES)}))`)
  // DI-QRY-2 filters: vs_id (and so corporation_id and vid), schema_id (and ecosystem_id, notarization), source,
  // revoked, created bounds; include_deleted false reads the live rows
  await knex.raw('CREATE INDEX digest_v_vs_idx ON digest_v (vs_id, entry_id)')
  await knex.raw('CREATE INDEX digest_v_schema_idx ON digest_v (schema_id, entry_id) WHERE schema_id IS NOT NULL')
  await knex.raw('CREATE INDEX digest_v_source_idx ON digest_v (source, entry_id)')
  await knex.raw('CREATE INDEX digest_v_revoked_idx ON digest_v (revoked, entry_id) WHERE revoked IS NOT NULL')
  await knex.raw('CREATE INDEX digest_v_created_idx ON digest_v (created, entry_id)')
  await knex.raw(`CREATE INDEX digest_v_live_vs_idx ON digest_v (vs_id, entry_id) WHERE ${LIVE}`)
  await knex.raw(`CREATE INDEX digest_v_live_idx ON digest_v (entry_id) WHERE ${LIVE}`)
  // DI-QRY-1 and DI-QRY-3 read every row of a digest; the expiry events find the row they name by digest, entry and end
  await knex.raw('CREATE INDEX digest_v_digest_idx ON digest_v (digest, entry_id) WHERE valid_to IS NULL')
  await knex.raw(
    'CREATE INDEX digest_v_expiry_idx ON digest_v (digest, vs_id, expires) WHERE valid_to IS NULL AND expires IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX digest_v_anchoring_idx ON digest_v (anchoring_record_id) WHERE anchoring_record_id IS NOT NULL'
  )
  // The expiry tick: entries with an end that is not reached, oldest end first then id, as the sweep takes them
  await knex.raw(`CREATE INDEX digest_v_due_idx ON digest_v (expires, entry_id) WHERE ${LIVE} AND expires IS NOT NULL`)
  // Ended rows by the block that ended them, for the sweep backlog
  await knex.raw(
    'CREATE INDEX digest_v_deleted_idx ON digest_v (deleted_height, entry_id) WHERE valid_to IS NULL AND deleted'
  )
}

export async function down(knex: Knex): Promise<void> {
  await dropEntityTables(knex, DIGEST)
}
