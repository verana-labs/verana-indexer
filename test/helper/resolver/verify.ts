import {
  type LookupKey,
  type ProofVerdict,
  type VerifyOptions,
  verifyDocument,
} from '../../../src/resolver/material/proof'

// verifyDocument over the bytes or text of a JSON document
export async function verifyDataIntegrity(
  documentBytes: Uint8Array | string,
  lookupKey: LookupKey,
  opts: VerifyOptions
): Promise<ProofVerdict> {
  let doc: unknown
  try {
    const text =
      typeof documentBytes === 'string'
        ? documentBytes
        : new TextDecoder('utf-8', { fatal: true }).decode(documentBytes)
    doc = JSON.parse(text)
  } catch {
    return { code: 'MALFORMED', detail: 'not JSON' }
  }
  return verifyDocument(doc, lookupKey, opts)
}
