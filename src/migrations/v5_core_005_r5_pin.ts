import type { Knex } from 'knex'

// Storage of the resolver pin: the listing block per ecosystem of a VTJSC record, the schema a credential's record named
// at the last fetch and what an unlisted record fixes, the entries of a whitelist version with their listing times, and
// identifier rows closed at genesis, which have no transition window.

// The check of `table` that holds `needle`, dropped and replaced by `replacement`
async function replaceCheck(knex: Knex, table: string, needle: string, replacement: string): Promise<void> {
  const { rows } = await knex.raw(
    `SELECT conname FROM pg_constraint
     WHERE conrelid = ?::regclass AND contype = 'c' AND pg_get_constraintdef(oid) LIKE ?`,
    [table, `%${needle}%`]
  )
  for (const { conname } of rows as { conname: string }[])
    await knex.raw('ALTER TABLE ?? DROP CONSTRAINT ??', [table, conname])
  await knex.raw(`ALTER TABLE ?? ADD CONSTRAINT ?? CHECK (${replacement})`, [table, `${table}_closed_check`])
}

export async function up(knex: Knex): Promise<void> {
  await knex.raw("ALTER TABLE vtjsc_record_v ADD COLUMN listed_from jsonb NOT NULL DEFAULT '{}'::jsonb")
  await knex.raw('ALTER TABLE did_credential ADD COLUMN vtjsc_schema_id int8, ADD COLUMN unlisted jsonb')
  await knex.raw('ALTER TABLE ecs_whitelist_version ADD COLUMN entries jsonb')
  // the schema a presented credential's record names for it; a URL may appear under more than one schema
  await knex.raw('ALTER TABLE resolver_presented_vtjsc ADD COLUMN schema_id int8')
  await knex.raw('ALTER TABLE resolver_presented_vtjsc DROP CONSTRAINT resolver_presented_vtjsc_pkey')
  await knex.raw(
    'CREATE UNIQUE INDEX resolver_presented_vtjsc_key ON resolver_presented_vtjsc (url_digest, did, eval_from, COALESCE(schema_id, -1))'
  )
  await replaceCheck(knex, 'vid_history', 'transition_until', '(replaced_at IS NULL) = (replaced_height IS NULL)')
  await replaceCheck(knex, 'ecosystem_vs_history', 'transition_until', '(until_at IS NULL) = (until_height IS NULL)')
}

export async function down(knex: Knex): Promise<void> {
  await replaceCheck(
    knex,
    'ecosystem_vs_history',
    'until_height',
    '(until_at IS NULL) = (until_height IS NULL) AND (until_at IS NULL) = (transition_until IS NULL)'
  )
  await replaceCheck(
    knex,
    'vid_history',
    'replaced_height',
    '(replaced_at IS NULL) = (replaced_height IS NULL) AND (replaced_at IS NULL) = (transition_until IS NULL)'
  )
  await knex.raw('DROP INDEX IF EXISTS resolver_presented_vtjsc_key')
  await knex.raw('ALTER TABLE resolver_presented_vtjsc DROP COLUMN schema_id')
  await knex.raw('ALTER TABLE resolver_presented_vtjsc ADD PRIMARY KEY (url_digest, did, eval_from)')
  await knex.raw('ALTER TABLE ecs_whitelist_version DROP COLUMN entries')
  await knex.raw('ALTER TABLE did_credential DROP COLUMN vtjsc_schema_id, DROP COLUMN unlisted')
  await knex.raw('ALTER TABLE vtjsc_record_v DROP COLUMN listed_from')
}
