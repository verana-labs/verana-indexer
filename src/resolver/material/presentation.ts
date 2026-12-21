import { asArray, digestJcs, isObject, jcs, parseRfc3339, sha256Hex, str } from './canonical'
import { lookupIn, type ParsedDidDocument } from './did_document'
import { type ProofVerdict, verifyDocument } from './proof'

export type CredentialFormat = 'W3C_VTC' | 'OTHER'

// A credential as a Linked Verifiable Presentation carries it
export interface ReadCredential {
  // sha-256 (hex) of the JCS canonical form; of the bytes as carried for another container
  identity: string
  format: CredentialFormat
  id: string | null
  issuerDid: string | null
  // credentialSubject.id; null for a container and for a subject with no id
  subjectId: string | null
  // credentialSchema.id, the URL of the VTJSC
  vtjscUrl: string | null
  validFrom: string | null
  validUntil: string | null
  validFromNs: bigint | null
  validUntilNs: bigint | null
  // digits after the nanosecond that are not all zero
  validFromRest: boolean
  validUntilRest: boolean
  // every date the credential has is an RFC 3339 date-time with a time offset
  datesValid: boolean
  // the credentialSubject as published
  claims: Record<string, unknown> | null
  digestSha384: string | null
  digestSha512: string | null
  // the credential as carried; null for a container that is not a JSON object
  document: Record<string, unknown> | null
}

export interface ReadPresentation {
  // the controller's signature over the presentation verified against the DID Document
  signature: ProofVerdict
  signatureValid: boolean
  // the ids of the credentials it carries, null where one has none
  credentialIds: (string | null)[]
  // the credentials of a presentation signed by the controller; none otherwise
  credentials: ReadCredential[]
}

const types = (doc: Record<string, unknown>): string[] =>
  asArray(doc.type).filter((t): t is string => typeof t === 'string')

const isVtc = (doc: Record<string, unknown>): boolean => {
  const t = types(doc)
  return t.includes('VerifiableCredential') && t.includes('VerifiableTrustCredential')
}

function actorId(value: unknown): string | null {
  if (typeof value === 'string') return value
  return isObject(value) ? str(value.id) : null
}

// credentialSchema as an object or a list of them: the id of the first that has one
export function schemaId(doc: Record<string, unknown>): string | null {
  for (const entry of asArray(doc.credentialSchema as unknown)) {
    if (isObject(entry) && typeof entry.id === 'string') return entry.id
  }
  return null
}

function read(element: unknown): ReadCredential {
  if (isObject(element) && isVtc(element)) {
    try {
      const canonical = jcs(element)
      const subject = isObject(element.credentialSubject) ? element.credentialSubject : null
      const from = 'validFrom' in element ? parseRfc3339(element.validFrom) : null
      const until = 'validUntil' in element ? parseRfc3339(element.validUntil) : null
      return {
        identity: sha256Hex(canonical),
        format: 'W3C_VTC',
        id: str(element.id),
        issuerDid: actorId(element.issuer),
        subjectId: subject ? str(subject.id) : null,
        vtjscUrl: schemaId(element),
        validFrom: str(element.validFrom),
        validUntil: str(element.validUntil),
        validFromNs: from?.ns ?? null,
        validUntilNs: until?.ns ?? null,
        validFromRest: from?.rest ?? false,
        validUntilRest: until?.rest ?? false,
        datesValid:
          ('validFrom' in element ? from !== null : true) && ('validUntil' in element ? until !== null : true),
        claims: subject,
        digestSha384: digestJcs(element, 'sha384'),
        digestSha512: digestJcs(element, 'sha512'),
        document: element,
      }
    } catch {
      // not I-JSON: it has no canonical form, so it is identified by the text as parsed
    }
  }
  const carried = typeof element === 'string' ? element : JSON.stringify(element)
  return {
    identity: sha256Hex(isObject(element) ? safeJcs(element) : carried),
    format: 'OTHER',
    id: isObject(element) ? str(element.id) : null,
    issuerDid: null,
    subjectId: null,
    vtjscUrl: null,
    validFrom: null,
    validUntil: null,
    validFromNs: null,
    validUntilNs: null,
    validFromRest: false,
    validUntilRest: false,
    datesValid: true,
    claims: null,
    digestSha384: null,
    digestSha512: null,
    document: isObject(element) ? element : null,
  }
}

function safeJcs(value: Record<string, unknown>): string {
  try {
    return jcs(value)
  } catch {
    return JSON.stringify(value)
  }
}

// A Linked Verifiable Presentation fetched for the DID of `doc`
// `known` is the verdict of an earlier verification of the same bytes against the same DID Document.
export function readPresentation(
  bytes: Uint8Array,
  doc: ParsedDidDocument,
  known?: ProofVerdict
): ReadPresentation | null {
  let json: unknown
  try {
    json = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(bytes))
  } catch {
    return null
  }
  if (!isObject(json)) return null
  const carried = asArray(json.verifiableCredential as unknown)
  const credentials = carried.map(read)
  const signature =
    known ??
    verifyDocument(json, lookupIn(doc, { controllerOnly: true }), { purposes: ['authentication', 'assertionMethod'] })
  const signatureValid = signature.code === 'OK'
  return {
    signature,
    signatureValid,
    credentialIds: credentials.map((c) => c.id),
    credentials: signatureValid ? credentials : [],
  }
}
