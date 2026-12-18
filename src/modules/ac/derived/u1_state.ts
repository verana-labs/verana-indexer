import { chunked, pgArray } from '../../../core/pg_array'
import { type Db, toNs, toRowNumber } from '../../../core/types'
import { wholeSecondsNs } from '../../_values'
import { CLOSURE_TABLE } from '../closure'
import { SHADOW_STATES, SHADOW_TABLE, type ShadowState } from '../shadow'
import {
  barredJoinsSql,
  entryBarredSql,
  entryExcludedSql,
  openWindowSql,
  renewalPendingSql,
  stateSql,
} from '../state_rules'
import type { DerivedPart } from './part'
import { u1Sync } from './u1_sync'
import type { CreationPath } from './u3_actions'

export const ACCREDITATION_STATES = SHADOW_STATES
export type AccreditationState = ShadowState

// The point a read is evaluated at: the response block and its time. `head` says the block is the last processed one; the
// shadow then answers, and a read that does not know looks it up.
export interface ReadPoint {
  height: number
  timeNs: bigint
  head?: boolean
}

export interface AccreditationFlags {
  accreditation_state: AccreditationState
  renewal_pending: boolean
  active: boolean
  recognized: boolean
  excluded_above: boolean
  barred: boolean
}

type Row = Record<string, unknown>

const live = (alias: string): string =>
  `${alias}.valid_from <= CAST(:height AS int8) AND (${alias}.valid_to IS NULL OR ${alias}.valid_to > CAST(:height AS int8))`

export const FLOOR = 'CAST(:floor AS int8)'

// The `barred` test of the entry `a` at :height over the rows of `barredJoinsSql`
export const versionsBarredSql = entryBarredSql()

// The join and the condition of an entry's state at :height and :floor: for a list at a past block, and for the flags
export const versionsJoinSql = barredJoinsSql('a', live)

export const versionsStateSql = stateSql(
  {
    deleted: 'a.deleted',
    endReason: 'a.end_reason',
    from: 'a.effective_from',
    until: 'a.effective_until',
    barred: versionsBarredSql,
  },
  FLOOR
)

export const versionsRenewalSql = renewalPendingSql({
  deleted: 'a.deleted',
  onboardingState: 'a.onboarding_state',
  from: 'a.effective_from',
})

// Some ancestor of the entry has an excluded participation or owner; deleted ancestors count
const EXCLUDED_ABOVE = `EXISTS (
  SELECT 1 FROM ${CLOSURE_TABLE} c
  JOIN accreditation_v an ON an.entry_id = c.ancestor_id AND ${live('an')}
  ${barredJoinsSql('an', live, 'x')}
  WHERE c.entry_id = a.entry_id AND ${entryExcludedSql('x')})`

const FLAGS = `
  SELECT f.entry_id, f.state AS accreditation_state, f.renewal_pending, f.state = 'ACTIVE' AS active,
    (f.open_window AND NOT f.participation_excluded AND NOT f.corporation_excluded) AS recognized,
    f.excluded_above, f.barred
  FROM (
    SELECT a.entry_id, ${versionsStateSql} AS state, ${versionsRenewalSql} AS renewal_pending,
      ${openWindowSql({ deleted: 'a.deleted', from: 'a.effective_from', until: 'a.effective_until' }, FLOOR)} AS open_window,
      COALESCE(pd.excluded, false) AS participation_excluded, COALESCE(td.excluded, false) AS corporation_excluded,
      ${versionsBarredSql} AS barred, ${EXCLUDED_ABOVE} AS excluded_above
    FROM accreditation_v a
    ${versionsJoinSql}
    WHERE a.entry_id = ANY (CAST(:ids AS int8[])) AND ${live('a')}
  ) f`

const flagsOfRow = (r: Row): AccreditationFlags => ({
  accreditation_state: r.accreditation_state as AccreditationState,
  renewal_pending: r.renewal_pending === true,
  active: r.active === true,
  recognized: r.recognized === true,
  excluded_above: r.excluded_above === true,
  barred: r.barred === true,
})

// State and flags from the versioned rows of the entries, their deposits, their owners' trust deposits and their ancestors
// at the block. An entry with no row at the block is left out.
export async function flagsFromVersions(
  db: Db,
  entryIds: number[],
  at: ReadPoint
): Promise<Map<number, AccreditationFlags>> {
  const out = new Map<number, AccreditationFlags>()
  for (const part of chunked([...new Set(entryIds)])) {
    const { rows } = (await db.raw(FLAGS, {
      ids: pgArray(part),
      height: String(at.height),
      floor: wholeSecondsNs(at.timeNs).toString(),
    })) as { rows: Row[] }
    for (const r of rows) out.set(Number(r.entry_id), flagsOfRow(r))
  }
  return out
}

// State and flags the head of the index serves: the shadow rows the tick keeps
export async function flagsFromShadow(db: Db, entryIds: number[]): Promise<Map<number, AccreditationFlags>> {
  const out = new Map<number, AccreditationFlags>()
  for (const part of chunked([...new Set(entryIds)])) {
    const rows = (await db(SHADOW_TABLE)
      .whereIn('entry_id', part.map(String))
      .select(
        'entry_id',
        'shadow_state',
        'renewal_pending',
        'shadow_active',
        'shadow_recognized',
        'shadow_excluded_above',
        'shadow_barred'
      )) as Row[]
    for (const r of rows)
      out.set(
        Number(r.entry_id),
        flagsOfRow({
          ...r,
          accreditation_state: r.shadow_state,
          active: r.shadow_active,
          recognized: r.shadow_recognized,
          excluded_above: r.shadow_excluded_above,
          barred: r.shadow_barred,
        })
      )
  }
  return out
}

// The point is the last processed block: the shadow holds exactly its state
async function isHead(db: Db, at: ReadPoint): Promise<boolean> {
  const row = (await db('indexer_state').where('id', 1).first('processed_height', 'processed_time_ns')) as
    | Row
    | undefined
  if (!row || row.processed_time_ns === null || row.processed_time_ns === undefined) return false
  return (
    toRowNumber(row.processed_height as string) === at.height &&
    wholeSecondsNs(toNs(row.processed_time_ns as string)) === wholeSecondsNs(at.timeNs)
  )
}

// What one request reads of the state of entries at its block, each entry once: the flags and the creation paths. At the
// last processed block the shadow answers; a past block never does, and an entry the shadow lacks is read from the versions.
export class StateReads {
  private head: Promise<boolean> | null = null
  private readonly flags = new Map<number, AccreditationFlags | null>()
  private readonly paths = new Map<number, CreationPath | null>()

  constructor(
    readonly db: Db,
    readonly at: ReadPoint
  ) {}

  private isHead(): Promise<boolean> {
    if (this.at.head !== undefined) return Promise.resolve(this.at.head)
    this.head ??= isHead(this.db, this.at)
    return this.head
  }

  // Entries with no row at the block are left out
  async flagsOf(entryIds: number[]): Promise<Map<number, AccreditationFlags>> {
    const missing = [...new Set(entryIds)].filter((id) => !this.flags.has(id))
    if (missing.length > 0) {
      const found = (await this.isHead())
        ? await flagsFromShadow(this.db, missing)
        : new Map<number, AccreditationFlags>()
      const rest = missing.filter((id) => !found.has(id))
      if (rest.length > 0) for (const [id, f] of await flagsFromVersions(this.db, rest, this.at)) found.set(id, f)
      for (const id of missing) this.flags.set(id, found.get(id) ?? null)
    }
    return present(entryIds, this.flags)
  }

  async pathsOf(entryIds: number[]): Promise<Map<number, CreationPath>> {
    const missing = [...new Set(entryIds)].filter((id) => !this.paths.has(id))
    if (missing.length > 0) {
      const found = await creationPathsOf(this.db, missing, this.at.height)
      for (const id of missing) this.paths.set(id, found.get(id) ?? null)
    }
    return present(entryIds, this.paths)
  }
}

function present<T>(ids: number[], held: Map<number, T | null>): Map<number, T> {
  const out = new Map<number, T>()
  for (const id of ids) {
    const v = held.get(id)
    if (v !== null && v !== undefined) out.set(id, v)
  }
  return out
}

// State and flags of entries at a point
export async function accreditationFlagsAt(
  db: Db,
  entryIds: number[],
  at: ReadPoint
): Promise<Map<number, AccreditationFlags>> {
  return new StateReads(db, at).flagsOf(entryIds)
}

// `active_root_accreditation_id` of schemas: the first entry of its roots whose state at the point is ACTIVE, else null
export async function activeRootsAt(
  db: Db,
  rootsBySchema: Map<number, number[]>,
  at: ReadPoint
): Promise<Map<number, number | null>> {
  const flags = await accreditationFlagsAt(db, [...rootsBySchema.values()].flat(), at)
  const out = new Map<number, number | null>()
  for (const [schemaId, roots] of rootsBySchema)
    out.set(schemaId, roots.find((id) => flags.get(id)?.accreditation_state === 'ACTIVE') ?? null)
  return out
}

const PATH_OF_EVENT: Record<string, CreationPath> = {
  start_onboarding: 'ONBOARDING',
  create_root_accreditation: 'ROOT',
  self_create_accreditation: 'SELF_CREATED',
}

// The path of an entry no event of the index created: its role and the modes of its schema
export function genesisCreationPath(
  role: string,
  hasValidator: boolean,
  issuerMode: string,
  verifierMode: string
): CreationPath {
  if (role === 'ECOSYSTEM' && !hasValidator) return 'ROOT'
  if (role === 'ISSUER' && issuerMode === 'ISSUER_ONBOARDING_MODE_OPEN') return 'SELF_CREATED'
  if (
    role === 'VERIFIER' &&
    (verifierMode === 'VERIFIER_ONBOARDING_MODE_OPEN' || verifierMode === 'VERIFIER_ONBOARDING_MODE_CREDENTIAL')
  )
    return 'SELF_CREATED'
  return 'ONBOARDING'
}

// `creation_path` of entries: the event that created each, and for an entry seeded from a genesis the rule of its role and
// the modes of its schema, which never change. The entry is read at the block; one with no row there is left out.
export async function creationPathsOf(db: Db, entryIds: number[], height: number): Promise<Map<number, CreationPath>> {
  const out = new Map<number, CreationPath>()
  const h = String(height)
  for (const ids of chunked([...new Set(entryIds)])) {
    const { rows } = (await db.raw(
      `SELECT a.entry_id, a.role, a.validator_accreditation_id, f.event_type, c.issuer_onboarding_mode, c.verifier_onboarding_mode
       FROM accreditation_v a
       LEFT JOIN LATERAL (
         SELECT i.event_type FROM activity_items i
         WHERE i.entity_type = 'ACCREDITATION' AND i.entity_key = a.entry_id::text ORDER BY i.id LIMIT 1
       ) f ON true
       LEFT JOIN credential_schema_v c ON c.entry_id = a.schema_id AND c.valid_from <= ?::int8 AND (c.valid_to IS NULL OR c.valid_to > ?::int8)
       WHERE a.entry_id = ANY (?::int8[]) AND a.valid_from <= ?::int8 AND (a.valid_to IS NULL OR a.valid_to > ?::int8)`,
      [h, h, pgArray(ids), h, h]
    )) as { rows: Row[] }
    for (const r of rows) {
      const made = typeof r.event_type === 'string' ? PATH_OF_EVENT[r.event_type] : undefined
      out.set(
        Number(r.entry_id),
        made ??
          genesisCreationPath(
            String(r.role),
            r.validator_accreditation_id !== null,
            String(r.issuer_onboarding_mode ?? ''),
            String(r.verifier_onboarding_mode ?? '')
          )
      )
    }
  }
  return out
}

// The shadow follows the versioned rows on every block, after the batches and the expiry of the block
export const u1Part: DerivedPart = { ticks: [u1Sync] }
