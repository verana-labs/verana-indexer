import type { Knex } from 'knex'
import { SHADOW_STATES, SHADOW_TABLE } from '../modules/ac/shadow'

const list = (names: readonly string[]): string => names.map((n) => `'${n}'`).join(', ')
const LIVE = 'live'

export async function up(knex: Knex): Promise<void> {
  // The head of the index for every accreditation: placement, window, the barred and excluded inputs and the served
  // state and flags. Head reads use it with the partial indexes below; reads at a past block never do.
  await knex.raw(`
    CREATE TABLE ${SHADOW_TABLE} (
      entry_id int8 PRIMARY KEY,
      vs_id int8 NOT NULL,
      schema_id int8 NOT NULL,
      role text NOT NULL,
      ecosystem_id int8 NOT NULL,
      corporation_id int8 NOT NULL,
      validator_accreditation_id int8,
      effective_from int8,
      effective_until int8,
      live bool NOT NULL DEFAULT true,
      renewal_pending bool NOT NULL DEFAULT false,
      participation_barred bool NOT NULL DEFAULT false,
      corporation_barred bool NOT NULL DEFAULT false,
      participation_excluded bool NOT NULL DEFAULT false,
      corporation_excluded bool NOT NULL DEFAULT false,
      counted bool NOT NULL DEFAULT false,
      shadow_state text NOT NULL DEFAULT 'PENDING',
      shadow_active bool NOT NULL DEFAULT false,
      shadow_recognized bool NOT NULL DEFAULT false,
      shadow_excluded_above bool NOT NULL DEFAULT false,
      shadow_barred bool NOT NULL DEFAULT false,
      CONSTRAINT ${SHADOW_TABLE}_state_chk CHECK (shadow_state IN (${list(SHADOW_STATES)}))
    )
  `)
  // the flips of a participation and of a corporation reach every entry of the key, deleted ones included
  await knex.raw(`CREATE INDEX ${SHADOW_TABLE}_key_idx ON ${SHADOW_TABLE} (vs_id, schema_id, role)`)
  await knex.raw(`CREATE INDEX ${SHADOW_TABLE}_corporation_idx ON ${SHADOW_TABLE} (corporation_id)`)
  await knex.raw(
    `CREATE INDEX ${SHADOW_TABLE}_validator_idx ON ${SHADOW_TABLE} (validator_accreditation_id) WHERE validator_accreditation_id IS NOT NULL`
  )
  // one partial index per list filter of the head
  await knex.raw(
    `CREATE INDEX ${SHADOW_TABLE}_live_state_idx ON ${SHADOW_TABLE} (shadow_state, entry_id) WHERE ${LIVE}`
  )
  await knex.raw(
    `CREATE INDEX ${SHADOW_TABLE}_live_active_idx ON ${SHADOW_TABLE} (entry_id) WHERE ${LIVE} AND shadow_active`
  )
  await knex.raw(
    `CREATE INDEX ${SHADOW_TABLE}_live_recognized_idx ON ${SHADOW_TABLE} (entry_id) WHERE ${LIVE} AND shadow_recognized`
  )
  await knex.raw(
    `CREATE INDEX ${SHADOW_TABLE}_live_excluded_above_idx ON ${SHADOW_TABLE} (entry_id) WHERE ${LIVE} AND shadow_excluded_above`
  )
  await knex.raw(
    `CREATE INDEX ${SHADOW_TABLE}_live_barred_idx ON ${SHADOW_TABLE} (entry_id) WHERE ${LIVE} AND shadow_barred`
  )
  await knex.raw(
    `CREATE INDEX ${SHADOW_TABLE}_live_renewal_idx ON ${SHADOW_TABLE} (entry_id) WHERE ${LIVE} AND renewal_pending`
  )
  // the window flips of the tick
  await knex.raw(
    `CREATE INDEX ${SHADOW_TABLE}_live_from_idx ON ${SHADOW_TABLE} (effective_from, entry_id) WHERE ${LIVE} AND effective_from IS NOT NULL`
  )
  await knex.raw(
    `CREATE INDEX ${SHADOW_TABLE}_live_until_idx ON ${SHADOW_TABLE} (effective_until, entry_id) WHERE ${LIVE} AND effective_until IS NOT NULL`
  )
  await knex.raw(`CREATE INDEX ${SHADOW_TABLE}_counted_idx ON ${SHADOW_TABLE} (entry_id) WHERE counted`)
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw(`DROP TABLE IF EXISTS ${SHADOW_TABLE}`)
}
