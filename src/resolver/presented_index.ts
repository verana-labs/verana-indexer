import type { Db } from '../core/types'
import type { DidEvaluation } from './material/evaluate'

// The fragment of a Linked VP service that carries the credentials a DID presents itself
export const SELF_PRESENTATION = /#vpr-schemas-[^#]*-vtc-vp$/

// The VTJSC URLs of the credentials the DID presents itself: fetched, signed by its controller, under the fragment
export function presentedUrls(evaluation: DidEvaluation): string[] {
  const own = new Set(
    evaluation.presentations
      .filter((p) => p.fetched && p.signatureValid === true && SELF_PRESENTATION.test(p.serviceId))
      .map((p) => p.ord)
  )
  const urls = new Set<string>()
  for (const c of evaluation.credentials) {
    if (c.vtjscUrl !== null && c.presentations.some((ord) => own.has(ord))) urls.add(c.vtjscUrl)
  }
  return [...urls].sort()
}

// The rows of the evaluation version written at `height`
export async function writePresentedIndex(db: Db, height: number, evaluation: DidEvaluation): Promise<void> {
  const where = { did: evaluation.did, eval_from: String(height) }
  await db('resolver_presented_vtjsc').where(where).delete()
  const urls = presentedUrls(evaluation)
  if (urls.length > 0) await db('resolver_presented_vtjsc').insert(urls.map((url) => ({ url, ...where })))
}
