import type { Knex } from 'knex'
import { createEntityTables, dropEntityTables } from '../core/store/entity_table'
import { EXCHANGE_KINDS, EXCHANGE_RECORD } from '../modules/ex/entities'

const list = (names: readonly string[]): string => names.map((n) => `'${n}'`).join(', ')

export async function up(knex: Knex): Promise<void> {
  await createEntityTables(knex, EXCHANGE_RECORD)
  await knex.raw(
    `ALTER TABLE exchange_record_v ADD CONSTRAINT exchange_record_v_kind_chk CHECK (kind IN (${list(EXCHANGE_KINDS)}))`
  )
  // EX-QRY-1 matches the exchange id in any case and several records may share one
  await knex.raw(
    'CREATE INDEX exchange_record_v_exchange_idx ON exchange_record_v (lower(exchange_id), entry_id) WHERE exchange_id IS NOT NULL'
  )
  // EX-QRY-2 filters
  await knex.raw('CREATE INDEX exchange_record_v_kind_idx ON exchange_record_v (kind, entry_id)')
  await knex.raw('CREATE INDEX exchange_record_v_tx_idx ON exchange_record_v (tx_hash, entry_id)')
  await knex.raw('CREATE INDEX exchange_record_v_schema_idx ON exchange_record_v (schema_id, entry_id)')
  await knex.raw('CREATE INDEX exchange_record_v_ecosystem_idx ON exchange_record_v (ecosystem_id, entry_id)')
  await knex.raw('CREATE INDEX exchange_record_v_payer_idx ON exchange_record_v (payer_vs_id, entry_id)')
  await knex.raw('CREATE INDEX exchange_record_v_corporation_idx ON exchange_record_v (corporation_id, entry_id)')
  await knex.raw(
    'CREATE INDEX exchange_record_v_issuer_acc_idx ON exchange_record_v (issuer_accreditation_id, entry_id) WHERE issuer_accreditation_id IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX exchange_record_v_verifier_acc_idx ON exchange_record_v (verifier_accreditation_id, entry_id) WHERE verifier_accreditation_id IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX exchange_record_v_vua_acc_idx ON exchange_record_v (vua_issuer_accreditation_id, entry_id) WHERE vua_issuer_accreditation_id IS NOT NULL'
  )
  // the issuer and verifier entries whichever form the record used; distinct groups by them within a schema
  await knex.raw(
    'CREATE INDEX exchange_record_v_issuer_entry_idx ON exchange_record_v (issuer_entry_id, schema_id, entry_id)'
  )
  await knex.raw(
    'CREATE INDEX exchange_record_v_verifier_entry_idx ON exchange_record_v (verifier_entry_id, schema_id, entry_id) WHERE verifier_entry_id IS NOT NULL'
  )
  await knex.raw('CREATE INDEX exchange_record_v_party_vs_idx ON exchange_record_v USING gin (party_vs_ids)')
  await knex.raw(
    'CREATE INDEX exchange_record_v_party_corporation_idx ON exchange_record_v USING gin (party_corporation_ids)'
  )
  await knex.raw('CREATE INDEX exchange_record_v_time_idx ON exchange_record_v (time_ns, entry_id)')
  // DI-QRY-3 anchorings and the duplicate test: the credential digest, then the payer and schema
  await knex.raw(
    'CREATE INDEX exchange_record_v_credential_digest_idx ON exchange_record_v (credential_digest, schema_id, payer_vs_id, entry_id) WHERE credential_digest IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX exchange_record_v_presentation_digest_idx ON exchange_record_v (presentation_digest, entry_id) WHERE presentation_digest IS NOT NULL'
  )
  await knex.raw(
    'CREATE INDEX exchange_record_v_digest_entry_idx ON exchange_record_v (digest_entry_id) WHERE digest_entry_id IS NOT NULL'
  )
  // INDEXER-QRY-6 `exchange_ids` matches the routing column in any case
  await knex.raw(
    'CREATE INDEX activity_items_exchange_lower_idx ON activity_items (lower(exchange_id), id) WHERE exchange_id IS NOT NULL'
  )
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('DROP INDEX IF EXISTS activity_items_exchange_lower_idx')
  await dropEntityTables(knex, EXCHANGE_RECORD)
}
