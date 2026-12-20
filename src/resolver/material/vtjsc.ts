import { asArray, isObject, str } from './canonical'
import { lookupIn, type ParsedDidDocument } from './did_document'
import { type ProofVerdict, verifyDocument } from './proof'

// What a VTJSC says, read from the bytes fetched at its URL
export interface ReadVtjsc {
  // the credential itself; the body may be it or a presentation that carries it
  credential: Record<string, unknown>
  signerDid: string | null
  vprRef: string | null
  digestSri: string | null
}

const VPR_REF = /^vpr:verana:([a-z0-9-]+):cs:([0-9]+)$/

// `vpr:verana:<vpr id>:cs:<n>` of the indexed VPR: the schema id; null for any other reference
export function schemaIdOfRef(ref: string | null, vprId: string): number | null {
  if (ref === null) return null
  const m = VPR_REF.exec(ref)
  if (!m || m[1] !== vprId) return null
  const n = Number(m[2])
  return Number.isSafeInteger(n) ? n : null
}

const typesOf = (doc: Record<string, unknown>): string[] =>
  asArray(doc.type).filter((t): t is string => typeof t === 'string')

const isJsc = (doc: Record<string, unknown>): boolean =>
  typesOf(doc).includes('VerifiableCredential') && typesOf(doc).includes('JsonSchemaCredential')

export function readVtjsc(bytes: Uint8Array, url: string): ReadVtjsc | null {
  let json: unknown
  try {
    json = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(bytes))
  } catch {
    return null
  }
  if (!isObject(json)) return null
  let credential: Record<string, unknown> | null = null
  if (isJsc(json)) credential = json
  else {
    // a presentation: the credential whose id is the URL, else the only VTJSC it carries
    const candidates = asArray(json.verifiableCredential as unknown)
      .filter(isObject)
      .filter(isJsc)
    credential = candidates.find((c) => c.id === url) ?? (candidates.length === 1 ? candidates[0] : null)
  }
  if (!credential) return null
  const subject = isObject(credential.credentialSubject) ? credential.credentialSubject : null
  const issuer = credential.issuer
  const jsonSchema = subject && isObject(subject.jsonSchema) ? subject.jsonSchema : null
  return {
    credential,
    signerDid: typeof issuer === 'string' ? issuer : isObject(issuer) ? str(issuer.id) : null,
    vprRef: jsonSchema ? str(jsonSchema.$ref) : null,
    digestSri: subject ? str(subject.digestSRI) : null,
  }
}

// The proof of the VTJSC against the signer's DID Document in force
export function verifyVtjsc(read: ReadVtjsc, signerDocument: ParsedDidDocument): ProofVerdict {
  return verifyDocument(read.credential, lookupIn(signerDocument), { purposes: ['assertionMethod'] })
}
