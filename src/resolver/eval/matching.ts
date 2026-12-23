import { windowEndOf } from '../../modules/vs/vid_history'
import type { IdentifierRow, MatchRole, Ns } from './types'
import { compareIds } from './util'

export interface RowMatch {
  row: IdentifierRow
  role: MatchRole
}

// What a DID matches in one entry
export interface EntryMatch {
  vsId: string
  corporationId: string
  role: MatchRole
  // FORMER only: the latest end of the windows of its matching rows
  transitionUntil: Ns | null
  rows: RowMatch[]
}

// The DID lookup at T: CURRENT when the row is open at T, FORMER while T is before the transition end
export function lookup(rows: IdentifierRow[], at: Ns): RowMatch[] {
  const out: RowMatch[] = []
  for (const row of rows) {
    if (row.acquiredAt > at) continue
    if (row.replacedAt === null || row.replacedAt > at) out.push({ row, role: 'CURRENT' })
    else if (row.transitionUntil !== null && at < row.transitionUntil) out.push({ row, role: 'FORMER' })
  }
  return out
}

// The anchored rule for effective issuance time t, over the rows of the lookup
export function anchoredRule(matches: RowMatch[], t: Ns): RowMatch[] {
  return matches.filter((m) => {
    if (m.row.acquiredAt > t) return false
    return m.role === 'CURRENT' || (m.row.replacedAt !== null && t < m.row.replacedAt)
  })
}

// The NO_DIGEST rule: a row acquired while another entry's window for the string was open matches once it closed
export function noDigestRule(rows: IdentifierRow[], matches: RowMatch[], at: Ns): RowMatch[] {
  return matches.filter((m) =>
    rows.every(
      (o) =>
        o.vsId === m.row.vsId ||
        o.replacedAt === null ||
        o.transitionUntil === null ||
        !(o.replacedAt <= m.row.acquiredAt && m.row.acquiredAt < o.transitionUntil) ||
        at >= o.transitionUntil
    )
  )
}

export function groupByEntry(matches: RowMatch[]): EntryMatch[] {
  const by = new Map<string, EntryMatch>()
  for (const m of matches) {
    let e = by.get(m.row.vsId)
    if (!e) {
      e = { vsId: m.row.vsId, corporationId: m.row.corporationId, role: m.role, transitionUntil: null, rows: [] }
      by.set(m.row.vsId, e)
    }
    e.rows.push(m)
    if (m.role === 'CURRENT') e.role = 'CURRENT'
  }
  for (const e of by.values()) {
    if (e.role === 'FORMER') {
      for (const m of e.rows) {
        const u = m.row.transitionUntil
        if (u !== null && (e.transitionUntil === null || u > e.transitionUntil)) e.transitionUntil = u
      }
    }
  }
  return [...by.values()].sort((a, b) => compareIds(a.vsId, b.vsId))
}

// Position of the earliest replacement of an entry's matching rows
function replacedKey(e: EntryMatch): { at: Ns; order: bigint } {
  let best: { at: Ns; order: bigint } | null = null
  for (const m of e.rows) {
    if (m.row.replacedAt === null) continue
    const k = { at: m.row.replacedAt, order: m.row.replacedOrder ?? BigInt(0) }
    if (!best || k.at < best.at || (k.at === best.at && k.order < best.order)) best = k
  }
  return best ?? { at: BigInt(0), order: BigInt(0) }
}

// The entry of the CURRENT match, else of the FORMER match with the earliest replaced_at (a tie: replaced first)
export function chooseEntry(entries: EntryMatch[]): EntryMatch | null {
  const current = entries.filter((e) => e.role === 'CURRENT')
  if (current.length) return current[0]
  let best: EntryMatch | null = null
  let bestKey: { at: Ns; order: bigint } | null = null
  for (const e of entries) {
    const k = replacedKey(e)
    if (!bestKey || k.at < bestKey.at || (k.at === bestKey.at && k.order < bestKey.order)) {
      best = e
      bestKey = k
    }
  }
  return best
}

// Is `a` later than `b` as the last holder: an open row, else the later end of window, on a tie the later replacement
function heldLater(a: IdentifierRow, b: IdentifierRow): boolean {
  if (a.replacedAt === null || b.replacedAt === null) return a.replacedAt === null && b.replacedAt !== null
  const x = windowEndOf(a) as Ns
  const y = windowEndOf(b) as Ns
  return x > y || (x === y && (a.replacedOrder ?? BigInt(0)) > (b.replacedOrder ?? BigInt(0)))
}

// The row of the entry that last held the string: the window that ended last, a row closed with no window included
export function lastHolder(rows: IdentifierRow[]): IdentifierRow | null {
  let best: IdentifierRow | null = null
  for (const r of rows) if (best === null || heldLater(r, best)) best = r
  return best
}

// The entry Resolve evaluates for a DID, as an entry that holds or held it (a row of the DID and that entry was opened
// at or before H, which `rows` are): the request's `vsId` when it names one, else the CURRENT match, else the FORMER
// match replaced first, else the last entry that held the DID. `match` is null when the DID does not match the entry
// at T; the result is null when `vsId` names an entry that never held the DID, or there is no row
export interface EvaluatedEntry {
  vsId: string
  corporationId: string
  match: EntryMatch | null
}

export function evaluatedEntry(rows: IdentifierRow[], at: Ns, vsId?: string): EvaluatedEntry | null {
  const entries = groupByEntry(lookup(rows, at))
  if (vsId !== undefined) {
    const held = rows.find((r) => r.vsId === vsId)
    if (!held) return null
    return { vsId, corporationId: held.corporationId, match: entries.find((e) => e.vsId === vsId) ?? null }
  }
  const chosen = chooseEntry(entries)
  if (chosen) return { vsId: chosen.vsId, corporationId: chosen.corporationId, match: chosen }
  const last = lastHolder(rows)
  return last ? { vsId: last.vsId, corporationId: last.corporationId, match: null } : null
}
