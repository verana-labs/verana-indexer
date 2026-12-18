import { barredSql } from '../td/barred'

// The state table and the flags as SQL, the one source of the shadow refresh and of the reads at a past block. The
// floor is the block time in whole seconds, as the node compares.

export interface StateColumns {
  deleted: string
  endReason: string
  from: string
  until: string
  barred: string
}

// The first matching row of the state table
export const stateSql = (c: StateColumns, floor: string): string =>
  `CASE
        WHEN ${c.deleted} THEN COALESCE(${c.endReason}, 'EXPIRED')
        WHEN ${c.from} IS NULL THEN 'PENDING'
        WHEN ${c.until} IS NOT NULL AND ${c.until} <= ${floor} THEN 'EXPIRED'
        WHEN ${c.barred} THEN 'BARRED'
        WHEN ${c.from} > ${floor} THEN 'FUTURE'
        ELSE 'ACTIVE'
      END`

// A live entry whose window holds the floor
export const openWindowSql = (c: Pick<StateColumns, 'deleted' | 'from' | 'until'>, floor: string): string =>
  `(NOT ${c.deleted} AND ${c.from} IS NOT NULL AND ${c.from} <= ${floor} AND (${c.until} IS NULL OR ${c.until} > ${floor}))`

export const renewalPendingSql = (c: { deleted: string; onboardingState: string; from: string }): string =>
  `(NOT ${c.deleted} AND ${c.onboardingState} = 'PENDING' AND ${c.from} IS NOT NULL)`

// The rows an entry reads for its barred flags: its service entry `<p>sv`, the live deposit of its key `<p>pd` and its
// owner's trust deposit `<p>td`; `at` is the condition of a versioned alias
export const barredJoinsSql = (entry: string, at: (alias: string) => string, p = ''): string =>
  `LEFT JOIN verifiable_service_v ${p}sv ON ${p}sv.entry_id = ${entry}.vs_id AND ${at(`${p}sv`)}
   LEFT JOIN participation_trust_deposit_v ${p}pd ON ${p}pd.vs_id = ${entry}.vs_id AND ${p}pd.schema_id = ${entry}.schema_id
     AND ${p}pd.role = ${entry}.role AND NOT ${p}pd.deleted AND ${at(`${p}pd`)}
   LEFT JOIN trust_deposit_v ${p}td ON ${p}td.entry_id = ${p}sv.corporation_id AND ${at(`${p}td`)}`

// `barred` of the rows above: the participation or its owner
export const entryBarredSql = (p = ''): string =>
  `(COALESCE(${barredSql(`${p}pd`)}, false) OR COALESCE(${barredSql(`${p}td`)}, false))`

// `excluded` of the participation or its owner
export const entryExcludedSql = (p = ''): string =>
  `(COALESCE(${p}pd.excluded, false) OR COALESCE(${p}td.excluded, false))`
