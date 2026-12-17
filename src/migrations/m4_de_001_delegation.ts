import type { Knex } from 'knex'
import { createEntityTables, dropEntityTables } from '../core/store/entity_table'
import { DELEGATE_AUTHORIZATION, FEE_GRANT, SPONSOR_FAILURE, SPONSORSHIP } from '../modules/de/entities'

const LIVE = 'valid_to IS NULL AND deleted = false'

export async function up(knex: Knex): Promise<void> {
  await createEntityTables(knex, DELEGATE_AUTHORIZATION)
  // DE-QRY-1 filters: corporation_id, delegate, msg_type; only_active (live, not expired) and cgf_accepted read the
  // live rows of a corporation
  await knex.raw('CREATE INDEX delegate_authorization_v_corp_idx ON delegate_authorization_v (corporation_id)')
  await knex.raw('CREATE INDEX delegate_authorization_v_delegate_idx ON delegate_authorization_v (delegate)')
  await knex.raw(
    'CREATE INDEX delegate_authorization_v_msg_types_idx ON delegate_authorization_v USING gin (msg_types)'
  )
  await knex.raw(
    `CREATE INDEX delegate_authorization_v_live_idx ON delegate_authorization_v (corporation_id, accepted_cgf_version) WHERE ${LIVE}`
  )
  await knex.raw(
    `CREATE INDEX delegate_authorization_v_expiry_idx ON delegate_authorization_v (expiration) WHERE ${LIVE} AND period IS NULL AND expiration IS NOT NULL`
  )
  // GF-QRY-4 history: the acceptance items of a corporation or of a delegate, by the parts of the key
  await knex.raw(`
    CREATE INDEX activity_items_delegate_corporation_idx ON activity_items ((split_part(entity_key, '/', 1)), id)
    WHERE entity_type = 'DELEGATE_AUTHORIZATION'
  `)
  await knex.raw(`
    CREATE INDEX activity_items_delegate_delegate_idx ON activity_items ((split_part(entity_key, '/', 2)), id)
    WHERE entity_type = 'DELEGATE_AUTHORIZATION'
  `)

  await createEntityTables(knex, FEE_GRANT)
  // DE-QRY-3 filters: kind, grantor_corporation_id, grantee, msg_type; only_active and allowance_present read the live
  // rows and their slots
  await knex.raw('CREATE INDEX fee_grant_v_grantor_idx ON fee_grant_v (grantor_corporation_id)')
  await knex.raw('CREATE INDEX fee_grant_v_grantee_idx ON fee_grant_v (grantee)')
  await knex.raw('CREATE INDEX fee_grant_v_kind_idx ON fee_grant_v (kind)')
  await knex.raw('CREATE INDEX fee_grant_v_msg_types_idx ON fee_grant_v USING gin (msg_types)')
  await knex.raw(`CREATE INDEX fee_grant_v_live_idx ON fee_grant_v (grantor_corporation_id, grantee) WHERE ${LIVE}`)
  await knex.raw(
    `CREATE INDEX fee_grant_v_expiry_idx ON fee_grant_v (expiration) WHERE ${LIVE} AND period IS NULL AND expiration IS NOT NULL`
  )

  await createEntityTables(knex, SPONSORSHIP)
  // DE-QRY-5 filters: sponsor, sponsored, covers_fees; active and elected read the live row of the sponsored corporation
  await knex.raw('CREATE INDEX sponsorship_v_sponsor_idx ON sponsorship_v (sponsor_corporation_id)')
  await knex.raw('CREATE INDEX sponsorship_v_sponsored_idx ON sponsorship_v (sponsored_corporation_id)')
  await knex.raw(
    `CREATE INDEX sponsorship_v_live_idx ON sponsorship_v (sponsored_corporation_id, sponsor_corporation_id) WHERE ${LIVE}`
  )
  await knex.raw(`CREATE INDEX sponsorship_v_covers_idx ON sponsorship_v (covers_fees) WHERE ${LIVE}`)

  await createEntityTables(knex, SPONSOR_FAILURE)
  // DE-QRY-6 filters: sponsor, sponsored, msg_type, time; the settlement of a message finds its failure by (tx, msg_index)
  await knex.raw('CREATE INDEX sponsor_failure_v_sponsor_idx ON sponsor_failure_v (sponsor_corporation_id)')
  await knex.raw('CREATE INDEX sponsor_failure_v_sponsored_idx ON sponsor_failure_v (sponsored_corporation_id)')
  await knex.raw('CREATE INDEX sponsor_failure_v_msg_type_idx ON sponsor_failure_v (msg_type)')
  await knex.raw('CREATE INDEX sponsor_failure_v_time_idx ON sponsor_failure_v (time_ns)')
  await knex.raw('CREATE INDEX sponsor_failure_v_tx_idx ON sponsor_failure_v (tx_hash, msg_index)')

  // The x/feegrant allowance of a (granter, grantee) slot, a row per span it was present; `valid_to` is the block
  // that removed it. `expires_at` is the instant a prune ends it, null for an allowance that is never pruned.
  await knex.raw(`
    CREATE TABLE feegrant_slot (
      granter text NOT NULL,
      grantee text NOT NULL,
      valid_from int8 NOT NULL,
      valid_to int8,
      expires_at int8,
      PRIMARY KEY (granter, grantee, valid_from),
      CHECK (valid_to IS NULL OR valid_to > valid_from)
    )
  `)
  await knex.raw(
    'CREATE UNIQUE INDEX feegrant_slot_open_idx ON feegrant_slot (granter, grantee) WHERE valid_to IS NULL'
  )
  await knex.raw('CREATE INDEX feegrant_slot_grantee_idx ON feegrant_slot (grantee, granter)')
  await knex.raw(
    'CREATE INDEX feegrant_slot_due_idx ON feegrant_slot (expires_at) WHERE valid_to IS NULL AND expires_at IS NOT NULL'
  )

  // One row per transaction that names a fee granter, a failed one included (DE-QRY-7)
  await knex.raw(`
    CREATE TABLE fee_payment (
      id int8 PRIMARY KEY,
      height int8 NOT NULL,
      tx_idx int4 NOT NULL,
      time_ns int8 NOT NULL,
      tx_hash text NOT NULL,
      fee jsonb NOT NULL,
      fee_payer text NOT NULL,
      payer_corporation_id int8,
      fee_granter text NOT NULL,
      granter_corporation_id int8,
      sponsor_corporation_id int8,
      sponsor_paid bool NOT NULL,
      grantee text NOT NULL,
      failed bool NOT NULL,
      UNIQUE (height, tx_idx)
    )
  `)
  await knex.raw('CREATE INDEX fee_payment_time_idx ON fee_payment (time_ns)')
  await knex.raw('CREATE INDEX fee_payment_fee_payer_idx ON fee_payment (fee_payer)')
  await knex.raw('CREATE INDEX fee_payment_grantee_idx ON fee_payment (grantee)')
  await knex.raw(
    'CREATE INDEX fee_payment_payer_corporation_idx ON fee_payment (payer_corporation_id) WHERE payer_corporation_id IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX fee_payment_granter_corporation_idx ON fee_payment (granter_corporation_id) WHERE granter_corporation_id IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX fee_payment_sponsor_corporation_idx ON fee_payment (sponsor_corporation_id) WHERE sponsor_corporation_id IS NOT NULL'
  )
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('DROP INDEX IF EXISTS activity_items_delegate_delegate_idx')
  await knex.raw('DROP INDEX IF EXISTS activity_items_delegate_corporation_idx')
  await knex.raw('DROP TABLE IF EXISTS fee_payment')
  await knex.raw('DROP TABLE IF EXISTS feegrant_slot')
  await dropEntityTables(knex, SPONSOR_FAILURE)
  await dropEntityTables(knex, SPONSORSHIP)
  await dropEntityTables(knex, FEE_GRANT)
  await dropEntityTables(knex, DELEGATE_AUTHORIZATION)
}
