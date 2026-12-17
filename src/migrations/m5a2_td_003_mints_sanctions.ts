import type { Knex } from 'knex'
import { MINT_TABLE } from '../modules/td/mints'
import { SANCTION_KINDS, SANCTION_TABLE } from '../modules/td/sanction_rows'

export async function up(knex: Knex): Promise<void> {
  // TD-QRY-12: one row per mint_trust_units event, ids in processing order. `accreditation_id` and `exchange_id` are set
  // when the closing event of the batch is processed. `vid` is read from the service entry at `height`.
  await knex.raw(`
    CREATE TABLE ${MINT_TABLE} (
      id int8 PRIMARY KEY,
      height int8 NOT NULL,
      time_ns int8 NOT NULL,
      tx_hash text,
      msg_index int4,
      msg text,
      corporation_id int8 NOT NULL,
      vs_id int8 NOT NULL,
      schema_id int8 NOT NULL,
      role text NOT NULL,
      ecosystem_id int8 NOT NULL,
      amount numeric NOT NULL,
      minted_tu numeric NOT NULL,
      minted_fiat numeric NOT NULL,
      tu_peg_value numeric NOT NULL,
      accreditation_id int8,
      exchange_id text
    )
  `)
  for (const [name, columns] of [
    ['corporation', 'corporation_id, id'],
    ['vs', 'vs_id, id'],
    ['schema', 'schema_id, id'],
    ['ecosystem', 'ecosystem_id, id'],
    ['role', 'role, id'],
    ['tx', 'tx_hash, id'],
    ['time', 'time_ns, id'],
    ['batch', 'height, tx_hash, msg_index'],
  ]) {
    await knex.raw(`CREATE INDEX ${MINT_TABLE}_${name}_idx ON ${MINT_TABLE} (${columns})`)
  }
  await knex.raw(
    `CREATE INDEX ${MINT_TABLE}_exchange_idx ON ${MINT_TABLE} (lower(exchange_id), id) WHERE exchange_id IS NOT NULL`
  )

  // TD-QRY-13: one row per slash, exclusion and repay event, ids in processing order. `ptd_entry_id` is the participation
  // deposit row the event changed: it holds the sums of that row and the latest slash and repayment by key.
  await knex.raw(`
    CREATE TABLE ${SANCTION_TABLE} (
      id int8 PRIMARY KEY,
      kind text NOT NULL,
      origin text NOT NULL,
      height int8 NOT NULL,
      time_ns int8 NOT NULL,
      tx_hash text,
      msg_index int4,
      proposal_id text,
      msg text,
      msg_type_url text,
      msg_type text,
      signer text,
      acting_corporation_id int8,
      corporation_id int8 NOT NULL,
      vs_id int8,
      schema_id int8,
      role text,
      ecosystem_id int8,
      ptd_entry_id int8,
      percent numeric,
      exclude bool,
      excluded bool,
      tu_amount numeric,
      slashed_fiat numeric,
      debt_tu numeric,
      debt_fiat numeric,
      repay_amount numeric,
      funding_account text,
      bar_change text,
      CONSTRAINT ${SANCTION_TABLE}_kind_chk CHECK (kind IN (${SANCTION_KINDS.map((k) => `'${k}'`).join(', ')})),
      CONSTRAINT ${SANCTION_TABLE}_bar_change_chk CHECK (bar_change IS NULL OR bar_change IN ('added', 'removed'))
    )
  `)
  for (const [name, columns] of [
    ['kind', 'kind, id'],
    ['corporation', 'corporation_id, id'],
    ['ecosystem', 'ecosystem_id, id'],
    ['time', 'time_ns, id'],
  ]) {
    await knex.raw(`CREATE INDEX ${SANCTION_TABLE}_${name}_idx ON ${SANCTION_TABLE} (${columns})`)
  }
  await knex.raw(
    `CREATE INDEX ${SANCTION_TABLE}_participation_idx ON ${SANCTION_TABLE} (vs_id, schema_id, role, kind, id) WHERE vs_id IS NOT NULL`
  )
  await knex.raw(
    `CREATE INDEX ${SANCTION_TABLE}_deposit_idx ON ${SANCTION_TABLE} (ptd_entry_id, kind, id) WHERE ptd_entry_id IS NOT NULL`
  )
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw(`DROP TABLE IF EXISTS ${SANCTION_TABLE}`)
  await knex.raw(`DROP TABLE IF EXISTS ${MINT_TABLE}`)
}
