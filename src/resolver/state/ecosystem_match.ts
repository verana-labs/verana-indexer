import type { Knex } from 'knex'
import { pgArray } from '../../core/pg_array'
import { groupByEntry, lookup } from '../eval/matching'
import type { EcosystemMove, IdentifierRow, MatchRole, Ns } from '../eval/types'

export interface EcosystemMatchOf {
  match: MatchRole
  transitionUntil: Ns | null
}

// How a DID matches the ecosystem whose entry is `vsId`: directly, or as an identifier of the former entry of a move
// within its window; null when it does not
export function ecosystemMatchOf(
  rows: IdentifierRow[],
  at: Ns,
  vsId: string,
  moves: readonly EcosystemMove[]
): EcosystemMatchOf | null {
  const direct = groupByEntry(lookup(rows, at)).find((e) => e.vsId === vsId)
  if (direct) return { match: direct.role, transitionUntil: direct.role === 'FORMER' ? direct.transitionUntil : null }
  for (const move of moves) {
    if (move.transitionUntil === null || at >= move.transitionUntil) continue
    const held = rows.some(
      (r) =>
        r.vsId === move.formerVsId &&
        r.acquiredHeight <= move.untilHeight &&
        (r.replacedHeight === null || r.replacedHeight > move.untilHeight)
    )
    if (held) return { match: 'FORMER', transitionUntil: move.transitionUntil }
  }
  return null
}

// Narrows a query on `ecosystem_v` to the ecosystems an entry of `entries` has as `vs_id`, or has had in a history row
// started at or before the block: the only ones a DID of those entries can match
export function ecosystemsOfEntries(
  query: Knex.QueryBuilder,
  alias: string,
  entries: readonly string[],
  height: number
): Knex.QueryBuilder {
  return query.where((w) =>
    w
      .whereRaw(`${alias}.vs_id = ANY(?::int8[])`, [pgArray(entries)])
      .orWhereRaw(
        `${alias}.entry_id IN (SELECT ecosystem_id FROM ecosystem_vs_history WHERE vs_id = ANY(?::int8[]) AND from_height <= ?::int8)`,
        [pgArray(entries), String(height)]
      )
  )
}
