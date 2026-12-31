import type { BlockCtx, TickSource, Trx } from '../../core/types'

export const PARTY_COUNT_TABLE = 'ecosystem_party_count'

// The ecosystems whose party set can have changed at the block: a held pair that appeared, went or moved, a schema, an
// ecosystem or a service entry that was written
const TOUCHED = `
  SELECT c.ecosystem_id AS id FROM accreditation_v a
    JOIN credential_schema_v c ON c.entry_id = a.schema_id AND c.valid_to IS NULL
    LEFT JOIN accreditation_v o ON o.entry_id = a.entry_id AND o.valid_to = CAST(:height AS int8)
    WHERE a.valid_from = CAST(:height AS int8)
      AND (o.entry_id IS NULL OR (o.deleted, o.vs_id, o.schema_id) IS DISTINCT FROM (a.deleted, a.vs_id, a.schema_id))
  UNION
  SELECT c.ecosystem_id FROM participation_trust_deposit_v p
    JOIN credential_schema_v c ON c.entry_id = p.schema_id AND c.valid_to IS NULL
    LEFT JOIN participation_trust_deposit_v o ON o.entry_id = p.entry_id AND o.valid_to = CAST(:height AS int8)
    WHERE p.valid_from = CAST(:height AS int8)
      AND (o.entry_id IS NULL OR (o.deleted, o.vs_id, o.schema_id) IS DISTINCT FROM (p.deleted, p.vs_id, p.schema_id))
  UNION
  SELECT c.ecosystem_id FROM credential_schema_v c WHERE c.valid_from = CAST(:height AS int8)
  UNION
  SELECT e.entry_id FROM ecosystem_v e WHERE e.valid_from = CAST(:height AS int8)
  UNION
  SELECT e.entry_id FROM verifiable_service_v s JOIN ecosystem_v e ON e.vs_id = s.entry_id AND e.valid_to IS NULL
    WHERE s.valid_from = CAST(:height AS int8)
  UNION
  SELECT c.ecosystem_id FROM verifiable_service_v s
    JOIN accreditation_v a ON a.vs_id = s.entry_id AND a.valid_to IS NULL AND NOT a.deleted
    JOIN credential_schema_v c ON c.entry_id = a.schema_id AND c.valid_to IS NULL
    WHERE s.valid_from = CAST(:height AS int8)
  UNION
  SELECT c.ecosystem_id FROM verifiable_service_v s
    JOIN participation_trust_deposit_v p ON p.vs_id = s.entry_id AND p.valid_to IS NULL AND NOT p.deleted
    JOIN credential_schema_v c ON c.entry_id = p.schema_id AND c.valid_to IS NULL
    WHERE s.valid_from = CAST(:height AS int8)`

// The count of every ecosystem of `scope`, as the head query counts the parties: distinct owners of the held services,
// the controller's corporation left out
const COUNT = (scope: string): string => `
  SELECT e.entry_id AS ecosystem_id, count(DISTINCT s.corporation_id)::int4 AS parties
  FROM ${scope} t
  JOIN ecosystem_v e ON e.entry_id = t.id AND e.valid_to IS NULL
  JOIN verifiable_service_v k ON k.entry_id = e.vs_id AND k.valid_to IS NULL
  JOIN credential_schema_v c ON c.ecosystem_id = e.entry_id AND c.valid_to IS NULL
  JOIN LATERAL (
    SELECT a.vs_id FROM accreditation_v a WHERE a.schema_id = c.entry_id AND a.valid_to IS NULL AND NOT a.deleted
    UNION ALL
    SELECT p.vs_id FROM participation_trust_deposit_v p WHERE p.schema_id = c.entry_id AND p.valid_to IS NULL AND NOT p.deleted
  ) h ON true
  JOIN verifiable_service_v s ON s.entry_id = h.vs_id AND s.valid_to IS NULL
  WHERE s.corporation_id <> k.corporation_id
  GROUP BY e.entry_id`

const REFRESH = `
  WITH touched AS (SELECT DISTINCT t.id FROM (${TOUCHED}) t JOIN ecosystem_v e ON e.entry_id = t.id AND e.valid_to IS NULL),
  counted AS (${COUNT('touched')})
  INSERT INTO ${PARTY_COUNT_TABLE} AS pc (ecosystem_id, parties)
  SELECT t.id, COALESCE(c.parties, 0) FROM touched t LEFT JOIN counted c ON c.ecosystem_id = t.id
  ON CONFLICT (ecosystem_id) DO UPDATE SET parties = EXCLUDED.parties WHERE pc.parties <> EXCLUDED.parties`

// Rewrites the count of the ecosystems the block touched
export async function syncPartyCounts(trx: Trx, height: number): Promise<number> {
  const result = await trx.raw(REFRESH, { height: String(height) })
  return result.rowCount ?? 0
}

// The count of every ecosystem from the rows in force, to compare with the kept table
export async function partyCountsFromRows(trx: Trx): Promise<Map<number, number>> {
  const rows = (
    await trx.raw(`WITH every AS (SELECT entry_id AS id FROM ecosystem_v WHERE valid_to IS NULL) ${COUNT('every')}`)
  ).rows as { ecosystem_id: string; parties: number }[]
  return new Map(rows.map((r) => [Number(r.ecosystem_id), r.parties]))
}

// Runs on every block, after the batches; the touched set is empty on most
export const partyCountTick: TickSource = {
  name: 'ec_party_count',
  async nextDue(): Promise<bigint | null> {
    return BigInt(0)
  },
  async run(ctx: BlockCtx, height: number): Promise<void> {
    await syncPartyCounts(ctx.trx, height)
  },
}
