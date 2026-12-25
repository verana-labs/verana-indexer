import type { Db } from '../core/types'
import { insertRows } from './insert_rows'
import type { DidEvaluation } from './material/evaluate'

// The fragment of a Linked VP service that carries the credentials a DID presents itself
export const SELF_PRESENTATION = /#vpr-schemas-[^#]*-vtc-vp$/

// The VTJSC URL of each credential the DID presents itself, with the schema its record named at the last fetch of the
// DID's material: fetched, signed by its controller, under the fragment
export function presentedUrls(evaluation: DidEvaluation): { url: string; schemaId: number | null }[] {
  const own = new Set(
    evaluation.presentations
      .filter((p) => p.fetched && p.signatureValid === true && SELF_PRESENTATION.test(p.serviceId))
      .map((p) => p.ord)
  )
  const rows = new Map<string, { url: string; schemaId: number | null }>()
  for (const c of evaluation.credentials) {
    if (c.vtjscUrl !== null && c.presentations.some((ord) => own.has(ord))) {
      rows.set(`${c.vtjscUrl}\0${c.vtjscSchemaId}`, { url: c.vtjscUrl, schemaId: c.vtjscSchemaId })
    }
  }
  return [...rows.values()].sort((a, b) =>
    a.url < b.url ? -1 : a.url > b.url ? 1 : (a.schemaId ?? -1) - (b.schemaId ?? -1)
  )
}

// The rows of the evaluation version written at `height`
export async function writePresentedIndex(db: Db, height: number, evaluation: DidEvaluation): Promise<void> {
  const where = { did: evaluation.did, eval_from: String(height) }
  await db('resolver_presented_vtjsc').where(where).delete()
  const urls = presentedUrls(evaluation)
  await insertRows(
    db,
    'resolver_presented_vtjsc',
    urls.map((u) => ({ url: u.url, schema_id: u.schemaId === null ? null : String(u.schemaId), ...where }))
  )
}
