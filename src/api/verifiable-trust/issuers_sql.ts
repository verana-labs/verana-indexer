// The issuer side of a selection, read from the reverse index of issuers (resolver_issuer_did: an issuer DID to the DIDs
// whose credentials it issued). An entry relies on the entries that match an issuer DID of a credential a DID of its own
// ever presented, transitively; windows of those edges are ignored, so the pairs are a superset of R(d) at any block.
import { pgArray } from '../../core/pg_array'
import type { Db } from '../../core/types'

type Row = Record<string, unknown>

export interface Reliance {
  // every entry the selector reaches or relies on
  closure: string[]
  // [e, q]: entry e is reached by the selector and relies on entry q (q = e included)
  pairs: [string, string][]
}

// One hop: the entries that match an issuer DID of a credential presented by a DID of each entry
const HOP = `
  SELECT DISTINCT p.e, m.vs_id AS q
  FROM unnest(CAST(:es AS int8[]), CAST(:qs AS int8[])) AS p(e, q)
  JOIN vid_history o ON o.vs_id = p.q
  JOIN resolver_issuer_did i ON i.did = o.vid
  JOIN vid_history m ON m.vid = i.issuer_did`

// The entries `reach` names and what each relies on, by hops of one statement each, so that every statement stays small
export async function relianceOf(db: Db, reach: string, bindings: Record<string, unknown>): Promise<Reliance> {
  const { rows } = (await db.raw(`SELECT DISTINCT r.vs_id FROM (${reach}) AS r(vs_id)`, bindings)) as { rows: Row[] }
  const seen = new Map<string, [string, string]>()
  let frontier: [string, string][] = rows.map((r) => [String(r.vs_id), String(r.vs_id)])
  for (const p of frontier) seen.set(`${p[0]}|${p[1]}`, p)
  while (frontier.length > 0) {
    const { rows: next } = (await db.raw(HOP, {
      es: pgArray(frontier.map((p) => p[0])),
      qs: pgArray(frontier.map((p) => p[1])),
    })) as { rows: Row[] }
    frontier = []
    for (const r of next) {
      const p: [string, string] = [String(r.e), String(r.q)]
      const key = `${p[0]}|${p[1]}`
      if (seen.has(key)) continue
      seen.set(key, p)
      frontier.push(p)
    }
  }
  const pairs = [...seen.values()]
  return { closure: [...new Set(pairs.map((p) => p[1]))], pairs }
}
