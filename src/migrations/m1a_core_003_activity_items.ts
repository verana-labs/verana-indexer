import type { Knex } from 'knex'

export async function up(knex: Knex): Promise<void> {
  await knex.raw(`
    CREATE TABLE activity_items (
      id int8 PRIMARY KEY,
      height int8 NOT NULL,
      time_ns int8 NOT NULL,
      origin text NOT NULL CHECK (origin IN ('GENESIS', 'TX', 'PROPOSAL', 'END_BLOCK')),
      tx_hash text,
      msg_index int4,
      proposal_id text,
      msg text,
      msg_type_url text,
      msg_type text,
      message jsonb,
      signer text,
      corporation_id text,
      event_module text,
      event_type text,
      attributes jsonb NOT NULL DEFAULT '{}'::jsonb,
      entity_type text NOT NULL,
      entity_key text NOT NULL,
      changes jsonb NOT NULL DEFAULT '{}'::jsonb,
      previous jsonb NOT NULL DEFAULT '{}'::jsonb,
      vs_ids int8[] NOT NULL DEFAULT '{}',
      corporation_ids int8[] NOT NULL DEFAULT '{}',
      corp_all bool NOT NULL DEFAULT false,
      vid_refs int8[] NOT NULL DEFAULT '{}',
      accounts text[] NOT NULL DEFAULT '{}',
      exchange_id text,
      network bool NOT NULL DEFAULT false
    )
  `)
  await knex.raw('CREATE INDEX activity_items_entity_idx ON activity_items (entity_type, entity_key, id)')
  await knex.raw('CREATE INDEX activity_items_height_idx ON activity_items (height, id)')
  await knex.raw('CREATE INDEX activity_items_vs_ids_idx ON activity_items USING gin (vs_ids)')
  await knex.raw('CREATE INDEX activity_items_corporation_ids_idx ON activity_items USING gin (corporation_ids)')
  await knex.raw('CREATE INDEX activity_items_vid_refs_idx ON activity_items USING gin (vid_refs)')
  await knex.raw('CREATE INDEX activity_items_accounts_idx ON activity_items USING gin (accounts)')
  await knex.raw(
    'CREATE INDEX activity_items_exchange_idx ON activity_items (exchange_id, id) WHERE exchange_id IS NOT NULL'
  )
  await knex.raw('CREATE INDEX activity_items_network_idx ON activity_items (id) WHERE network')
  await knex.raw('CREATE INDEX activity_items_corp_all_idx ON activity_items (id) WHERE corp_all')
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('DROP TABLE IF EXISTS activity_items')
}
