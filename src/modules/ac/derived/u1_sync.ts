import { CHUNK, pgArray } from '../../../core/pg_array'
import type { BlockCtx, TickSource, Trx } from '../../../core/types'
import { wholeSecondsNs } from '../../_values'
import { barredSql } from '../../td/barred'
import { CLOSURE_TABLE } from '../closure'
import { SHADOW_TABLE } from '../shadow'
import { openWindowSql, renewalPendingSql, stateSql } from '../state_rules'

const FLOOR = 'CAST(:floor AS int8)'

// The entries that can have changed at the block: their rows, their deposits, their owners' trust deposits and the windows
// that open or close since the previous block
const DIRTY = `
  SELECT entry_id FROM accreditation_v WHERE valid_from = CAST(:height AS int8)
  UNION
  SELECT s.entry_id FROM ${SHADOW_TABLE} s
  JOIN participation_trust_deposit_v p ON p.valid_from = CAST(:height AS int8)
    AND p.vs_id = s.vs_id AND p.schema_id = s.schema_id AND p.role = s.role
  UNION
  SELECT s.entry_id FROM ${SHADOW_TABLE} s JOIN trust_deposit_v t ON t.valid_from = CAST(:height AS int8) AND t.entry_id = s.corporation_id
  UNION
  SELECT entry_id FROM ${SHADOW_TABLE} WHERE live AND effective_from > CAST(:previous AS int8) AND effective_from <= CAST(:floor AS int8)
  UNION
  SELECT entry_id FROM ${SHADOW_TABLE} WHERE live AND effective_until > CAST(:previous AS int8) AND effective_until <= CAST(:floor AS int8)`

// One statement: the new row of every dirty entry, written where it differs. It answers the new entries and the ones whose
// own `excluded` changed, the sets whose `excluded_above` is read again.
const REFRESH = `
  WITH dirty AS (${DIRTY}),
  calc AS (
    SELECT a.entry_id, a.vs_id, a.schema_id, a.role, c.ecosystem_id, v.corporation_id, a.validator_accreditation_id,
      a.effective_from, a.effective_until, NOT a.deleted AS live, a.deleted, a.end_reason,
      ${renewalPendingSql({ deleted: 'a.deleted', onboardingState: 'a.onboarding_state', from: 'a.effective_from' })} AS renewal_pending,
      COALESCE(p.excluded, false) AS pe, COALESCE(${barredSql('p')}, false) AS pb,
      COALESCE(t.excluded, false) AS ce, COALESCE(${barredSql('t')}, false) AS cb,
      o.excluded IS NULL AS fresh, COALESCE(o.excluded, false) AS old_excluded
    FROM dirty d
    CROSS JOIN LATERAL (
      SELECT x.entry_id, x.vs_id, x.schema_id, x.role, x.validator_accreditation_id, x.effective_from, x.effective_until,
        x.deleted, x.end_reason, x.onboarding_state
      FROM accreditation_v x WHERE x.entry_id = d.entry_id AND x.valid_to IS NULL OFFSET 0) a
    CROSS JOIN LATERAL (
      SELECT y.ecosystem_id FROM credential_schema_v y WHERE y.entry_id = a.schema_id AND y.valid_to IS NULL OFFSET 0) c
    CROSS JOIN LATERAL (
      SELECT y.corporation_id FROM verifiable_service_v y WHERE y.entry_id = a.vs_id AND y.valid_to IS NULL OFFSET 0) v
    LEFT JOIN LATERAL (
      SELECT y.excluded, y.unrepaid_slash FROM participation_trust_deposit_v y
      WHERE y.vs_id = a.vs_id AND y.schema_id = a.schema_id AND y.role = a.role AND y.valid_to IS NULL AND NOT y.deleted
      OFFSET 0) p ON true
    LEFT JOIN LATERAL (
      SELECT y.excluded, y.unrepaid_slash FROM trust_deposit_v y WHERE y.entry_id = v.corporation_id AND y.valid_to IS NULL
      OFFSET 0) t ON true
    LEFT JOIN LATERAL (
      SELECT s.participation_excluded OR s.corporation_excluded AS excluded FROM ${SHADOW_TABLE} s
      WHERE s.entry_id = d.entry_id OFFSET 0) o ON true
  ),
  next AS (
    SELECT calc.*, (calc.pb OR calc.cb) AS barred,
      ${stateSql({ deleted: 'calc.deleted', endReason: 'calc.end_reason', from: 'calc.effective_from', until: 'calc.effective_until', barred: '(calc.pb OR calc.cb)' }, FLOOR)} AS state,
      ${openWindowSql({ deleted: 'calc.deleted', from: 'calc.effective_from', until: 'calc.effective_until' }, FLOOR)} AS open_window
    FROM calc
  ),
  written AS (
    INSERT INTO ${SHADOW_TABLE} AS s (
      entry_id, vs_id, schema_id, role, ecosystem_id, corporation_id, validator_accreditation_id, effective_from,
      effective_until, live, renewal_pending, participation_barred, corporation_barred, participation_excluded,
      corporation_excluded, shadow_state, shadow_active, shadow_recognized, shadow_barred)
    SELECT n.entry_id, n.vs_id, n.schema_id, n.role, n.ecosystem_id, n.corporation_id, n.validator_accreditation_id,
      n.effective_from, n.effective_until, n.live, n.renewal_pending, n.pb, n.cb, n.pe, n.ce,
      n.state, n.state = 'ACTIVE', (n.open_window AND NOT n.pe AND NOT n.ce), n.barred
    FROM next n
    ON CONFLICT (entry_id) DO UPDATE SET
      effective_from = EXCLUDED.effective_from, effective_until = EXCLUDED.effective_until, live = EXCLUDED.live,
      renewal_pending = EXCLUDED.renewal_pending, participation_barred = EXCLUDED.participation_barred,
      corporation_barred = EXCLUDED.corporation_barred, participation_excluded = EXCLUDED.participation_excluded,
      corporation_excluded = EXCLUDED.corporation_excluded, shadow_state = EXCLUDED.shadow_state,
      shadow_active = EXCLUDED.shadow_active, shadow_recognized = EXCLUDED.shadow_recognized,
      shadow_barred = EXCLUDED.shadow_barred
    WHERE (s.effective_from, s.effective_until, s.live, s.renewal_pending, s.participation_barred, s.corporation_barred,
        s.participation_excluded, s.corporation_excluded, s.shadow_state, s.shadow_active, s.shadow_recognized,
        s.shadow_barred)
      IS DISTINCT FROM (EXCLUDED.effective_from, EXCLUDED.effective_until, EXCLUDED.live, EXCLUDED.renewal_pending,
        EXCLUDED.participation_barred, EXCLUDED.corporation_barred, EXCLUDED.participation_excluded,
        EXCLUDED.corporation_excluded, EXCLUDED.shadow_state, EXCLUDED.shadow_active, EXCLUDED.shadow_recognized,
        EXCLUDED.shadow_barred)
    RETURNING s.entry_id
  ),
  changes AS (
    SELECT n.entry_id, n.fresh, (NOT n.fresh AND n.old_excluded <> (n.pe OR n.ce)) AS flipped FROM next n
  )
  SELECT CAST((SELECT count(*) FROM dirty) AS int) AS dirty_count, CAST((SELECT count(*) FROM calc) AS int) AS calc_count,
    CAST((SELECT count(*) FROM written) AS int) AS written_count,
    COALESCE((SELECT array_agg(entry_id) FROM changes WHERE fresh), '{}') AS fresh,
    COALESCE((SELECT array_agg(entry_id) FROM changes WHERE flipped), '{}') AS flipped`

// `excluded_above` of the given entries and of every entry below one of the flipped ones, from the flags of the ancestors
const ABOVE = `
  UPDATE ${SHADOW_TABLE} s SET shadow_excluded_above = x.ea
  FROM (
    SELECT d.entry_id, EXISTS (
      SELECT 1 FROM ${CLOSURE_TABLE} c JOIN ${SHADOW_TABLE} a ON a.entry_id = c.ancestor_id
      WHERE c.entry_id = d.entry_id AND (a.participation_excluded OR a.corporation_excluded)
    ) AS ea
    FROM ${SHADOW_TABLE} d
    WHERE d.entry_id IN (
      SELECT unnest(CAST(:fresh AS int8[]))
      UNION
      SELECT c.entry_id FROM ${CLOSURE_TABLE} c WHERE c.ancestor_id = ANY (CAST(:flipped AS int8[]))
    )
  ) x
  WHERE s.entry_id = x.entry_id AND s.shadow_excluded_above <> x.ea`

export interface SyncPoint {
  height: number
  timeNs: bigint
  // the time of the previous block
  afterNs: bigint
}

export interface SyncResult {
  dirty: number
  written: number
  above: number
}

// Rows changed; the two sets are read in chunks
export async function refreshExcludedAbove(trx: Trx, fresh: number[], flipped: number[]): Promise<number> {
  let changed = 0
  const size = Math.max(fresh.length, flipped.length)
  for (let at = 0; at < size; at += CHUNK) {
    const result = await trx.raw(ABOVE, {
      fresh: pgArray(fresh.slice(at, at + CHUNK)),
      flipped: pgArray(flipped.slice(at, at + CHUNK)),
    })
    changed += result.rowCount ?? 0
  }
  return changed
}

type Counts = { dirty_count: number; calc_count: number; written_count: number; fresh: string[]; flipped: string[] }

// Brings the shadow to the state of the block: the changed entries in one statement, then their `excluded_above`. An
// entry whose schema or service entry is not indexed gets no row and is logged.
export async function syncShadow(trx: Trx, point: SyncPoint, log?: BlockCtx['log']): Promise<SyncResult> {
  const { rows } = (await trx.raw(REFRESH, {
    height: String(point.height),
    previous: wholeSecondsNs(point.afterNs).toString(),
    floor: wholeSecondsNs(point.timeNs).toString(),
  })) as { rows: Counts[] }
  const r = rows[0]
  if (r.dirty_count !== r.calc_count)
    log?.warn('ac shadow: entries without a schema or a service entry are left out', {
      height: point.height,
      missing: r.dirty_count - r.calc_count,
    })
  const fresh = r.fresh.map(Number)
  const flipped = r.flipped.map(Number)
  const above = await refreshExcludedAbove(trx, fresh, flipped)
  return { dirty: r.dirty_count, written: r.written_count, above }
}

// Runs on every block: the dirty set is empty on most, and costs a few index reads
export const u1Sync: TickSource = {
  name: 'ac_shadow',
  async nextDue(): Promise<bigint | null> {
    return BigInt(0)
  },
  async run(ctx: BlockCtx, height: number, timeNs: bigint, afterNs: bigint): Promise<void> {
    await syncShadow(ctx.trx, { height, timeNs, afterNs }, ctx.log)
  },
}
