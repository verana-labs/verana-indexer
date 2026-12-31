import type { BlockCtx, TickSource, Trx } from '../../core/types'

export const CORPORATION_TU_TABLE = 'corporation_tu'

// The corporations a block wrote, and those whose deposit it wrote
const TOUCHED = `
  SELECT entry_id FROM corporation_v WHERE valid_from = CAST(:height AS int8)
  UNION
  SELECT entry_id FROM trust_deposit_v WHERE valid_from = CAST(:height AS int8)`

const REFRESH = `
  WITH touched AS (${TOUCHED})
  INSERT INTO ${CORPORATION_TU_TABLE} AS k (entry_id, tu)
  SELECT c.entry_id, COALESCE(t.tu, 0)
  FROM touched x
  JOIN corporation_v c ON c.entry_id = x.entry_id AND c.valid_to IS NULL
  LEFT JOIN trust_deposit_v t ON t.entry_id = c.entry_id AND t.valid_to IS NULL
  ON CONFLICT (entry_id) DO UPDATE SET tu = EXCLUDED.tu WHERE k.tu::text <> EXCLUDED.tu::text`

// Rewrites the tu of the corporations the block touched
export async function syncCorporationTu(trx: Trx, height: number): Promise<number> {
  const result = await trx.raw(REFRESH, { height: String(height) })
  return result.rowCount ?? 0
}

// The tu of every live corporation from the rows in force, to compare with the kept table
export async function corporationTuFromRows(trx: Trx): Promise<Map<number, string>> {
  const rows = (
    await trx.raw(`
      SELECT c.entry_id, COALESCE(t.tu, 0)::text AS tu FROM corporation_v c
      LEFT JOIN trust_deposit_v t ON t.entry_id = c.entry_id AND t.valid_to IS NULL
      WHERE c.valid_to IS NULL`)
  ).rows as { entry_id: string; tu: string }[]
  return new Map(rows.map((r) => [Number(r.entry_id), r.tu]))
}

// Runs on every block, after the batches; the touched set is empty on most
export const corporationTuTick: TickSource = {
  name: 'co_tu',
  async nextDue(): Promise<bigint | null> {
    return BigInt(0)
  },
  async run(ctx: BlockCtx, height: number): Promise<void> {
    await syncCorporationTu(ctx.trx, height)
  },
}
