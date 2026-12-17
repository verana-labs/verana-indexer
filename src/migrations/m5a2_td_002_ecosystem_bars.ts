import type { Knex } from 'knex'
import { createEntityTables, dropEntityTables } from '../core/store/entity_table'
import { BAR_END_REASONS, ECOSYSTEM_BAR } from '../modules/td/bars'

const LIVE = 'valid_to IS NULL AND deleted = false'
const list = (names: readonly string[]): string => names.map((n) => `'${n}'`).join(', ')

export async function up(knex: Knex): Promise<void> {
  await createEntityTables(knex, ECOSYSTEM_BAR)
  await knex.raw(
    `ALTER TABLE ecosystem_bar_v ADD CONSTRAINT ecosystem_bar_v_end_reason_chk CHECK (end_reason IS NULL OR end_reason IN (${list(BAR_END_REASONS)}))`
  )
  // TD-QRY-8 filters (ecosystem, corporation), `ecosystem_bars` of a deposit, `barred_corporations` of an ecosystem,
  // `ecosystem_barred` of a participation and the participants `barred` filter
  await knex.raw('CREATE INDEX ecosystem_bar_v_ecosystem_idx ON ecosystem_bar_v (ecosystem_id, corporation_id)')
  await knex.raw('CREATE INDEX ecosystem_bar_v_corporation_idx ON ecosystem_bar_v (corporation_id, ecosystem_id)')
  await knex.raw(
    `CREATE INDEX ecosystem_bar_v_live_ecosystem_idx ON ecosystem_bar_v (ecosystem_id, entry_id) WHERE ${LIVE}`
  )
  await knex.raw(
    `CREATE INDEX ecosystem_bar_v_live_corporation_idx ON ecosystem_bar_v (corporation_id, entry_id) WHERE ${LIVE}`
  )
  await knex.raw('CREATE INDEX ecosystem_bar_v_deleted_idx ON ecosystem_bar_v (deleted_height, entry_id) WHERE deleted')
}

export async function down(knex: Knex): Promise<void> {
  await dropEntityTables(knex, ECOSYSTEM_BAR)
}
