import type { Knex } from 'knex'

// The number of party corporations of each ecosystem at the head: the corporations other than the controller that hold a
// live accreditation or a live participation deposit under a schema of the ecosystem. The applier keeps it; a read at a
// past block does not use it.

export async function up(knex: Knex): Promise<void> {
  await knex.raw(`
    CREATE TABLE ecosystem_party_count (
      ecosystem_id int8 PRIMARY KEY,
      parties int4 NOT NULL
    )
  `)
  await knex.raw(`
    INSERT INTO ecosystem_party_count (ecosystem_id, parties)
    SELECT e.entry_id, count(DISTINCT s.corporation_id)::int4
    FROM ecosystem_v e
    JOIN verifiable_service_v k ON k.entry_id = e.vs_id AND k.valid_to IS NULL
    JOIN credential_schema_v c ON c.ecosystem_id = e.entry_id AND c.valid_to IS NULL
    JOIN LATERAL (
      SELECT a.vs_id FROM accreditation_v a WHERE a.schema_id = c.entry_id AND a.valid_to IS NULL AND NOT a.deleted
      UNION ALL
      SELECT p.vs_id FROM participation_trust_deposit_v p WHERE p.schema_id = c.entry_id AND p.valid_to IS NULL AND NOT p.deleted
    ) h ON true
    JOIN verifiable_service_v s ON s.entry_id = h.vs_id AND s.valid_to IS NULL
    WHERE e.valid_to IS NULL AND s.corporation_id <> k.corporation_id
    GROUP BY e.entry_id
  `)
}

export async function down(knex: Knex): Promise<void> {
  await knex.raw('DROP TABLE IF EXISTS ecosystem_party_count CASCADE')
}
