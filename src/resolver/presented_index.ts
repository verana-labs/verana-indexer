import type { Db } from '../core/types'
import { keysEnd, latest } from './eval/util'
import { insertRows } from './insert_rows'
import type { DidEvaluation } from './material/evaluate'

// The fragment of a Linked VP service that carries the credentials a DID presents itself
export const SELF_PRESENTATION = /#vpr-schemas-[^#]*-vtc-vp$/

// The largest value of a bigint column: an end past it is never reached by a block time
const INT8_MAX = 9223372036854775807n
const INT8_MIN = -9223372036854775808n

export interface PresentedRow {
  url: string
  // the schema the record named at the last fetch of the DID's material
  schemaId: number | null
  // unlisted at the re-evaluation, which fixed `unlistedSchemaId`, null included
  unlisted: boolean
  unlistedSchemaId: string | null
  // from this time no Linked VP that carries the credentials is signed; null when one of them has no end
  keysEndNs: bigint | null
}

const clamp = (ns: bigint): bigint => (ns > INT8_MAX ? INT8_MAX : ns < INT8_MIN ? INT8_MIN : ns)

const order = (a: PresentedRow, b: PresentedRow): number =>
  (a.url < b.url ? -1 : a.url > b.url ? 1 : 0) || (a.schemaId ?? -1) - (b.schemaId ?? -1)

// One row per VTJSC URL and schema of the credentials the DID presents itself
export function presentedRows(evaluation: DidEvaluation): PresentedRow[] {
  // the end of each presentation of the DID's own credentials
  const own = new Map(
    evaluation.presentations
      .filter((p) => p.fetched && p.signatureValid === true && SELF_PRESENTATION.test(p.serviceId))
      .map((p) => [p.ord, keysEnd(p.proofKeys ?? [])])
  )
  const rows = new Map<string, PresentedRow>()
  for (const c of evaluation.credentials) {
    const ends = c.presentations.flatMap((ord) => (own.has(ord) ? [own.get(ord) as bigint | null] : []))
    if (c.vtjscUrl === null || ends.length === 0) continue
    const row: PresentedRow = {
      url: c.vtjscUrl,
      schemaId: c.vtjscSchemaId,
      unlisted: c.unlisted !== null,
      unlistedSchemaId: c.unlisted?.schemaId ?? null,
      keysEndNs: null,
    }
    const key = [row.url, row.schemaId, row.unlisted, row.unlistedSchemaId].join('\0')
    const held = rows.get(key)
    if (held) ends.push(held.keysEndNs)
    // the latest end counts, and none when one has none
    const end = ends.includes(null) ? null : latest(ends as bigint[])
    rows.set(key, { ...row, keysEndNs: end === null ? null : clamp(end) })
  }
  return [...rows.values()].sort(order)
}

// The rows of the evaluation version written at `height`
export async function writePresentedIndex(db: Db, height: number, evaluation: DidEvaluation): Promise<void> {
  const where = { did: evaluation.did, eval_from: String(height) }
  await db('resolver_presented_vtjsc').where(where).delete()
  await insertRows(
    db,
    'resolver_presented_vtjsc',
    presentedRows(evaluation).map((u) => ({
      url: u.url,
      schema_id: u.schemaId === null ? null : String(u.schemaId),
      unlisted: u.unlisted,
      unlisted_schema_id: u.unlistedSchemaId,
      keys_end_ns: u.keysEndNs === null ? null : String(u.keysEndNs),
      ...where,
    }))
  )
}
