import { createHash } from 'node:crypto'
import { parseBody } from './body'
import { asArray, digestJcs, isObject, jcs, parseDateTimeStamp, sha256Hex, str } from './canonical'
import { lookupIn, type ParsedDidDocument } from './did_document'
import { type ProofVerdict, verifyDocument } from './proof'

export type CredentialFormat = 'W3C_VTC' | 'OTHER'

// A credential as a Linked Verifiable Presentation carries it
export interface ReadCredential {
  // sha-256 (hex) of the JCS canonical form of the element, a string or an object
  identity: string
  // SHA-384 of that form as `sha384-<base64>`
  digestSri: string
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
  // every date the credential has is a dateTimeStamp, or one without its offset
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
      const from = 'validFrom' in element ? parseDateTimeStamp(element.validFrom) : null
      const until = 'validUntil' in element ? parseDateTimeStamp(element.validUntil) : null
      const digestSha384 = digestJcs(element, 'sha384')
      return {
        identity: sha256Hex(canonical),
        digestSri: `sha384-${digestSha384}`,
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
        digestSha384,
        digestSha512: digestJcs(element, 'sha512'),
        document: element,
      }
    } catch {
      // not I-JSON: it has no canonical form, so it is identified by the text as parsed
    }
  }
  const carried = safeJcs(element)
  return {
    identity: sha256Hex(carried),
    digestSri: `sha384-${createHash('sha384').update(carried, 'utf8').digest('base64')}`,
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

// a value with no JCS form (a lone surrogate) is taken as JSON writes it
function safeJcs(value: unknown): string {
  try {
    return jcs(value)
  } catch {
    return JSON.stringify(value)
  }
}

// A Linked Verifiable Presentation fetched for the DID of `doc`
// `known` is the verdict of an earlier verification of the same bytes against the same DID Document.
export async function readPresentation(
  bytes: Uint8Array,
  doc: ParsedDidDocument,
  known?: ProofVerdict
): Promise<ReadPresentation | null> {
  const json = parseBody(bytes)
  if (!isObject(json)) return null
  const carried = asArray(json.verifiableCredential as unknown)
  const credentials = carried.map(read)
  const signature =
    known ?? (await verifyDocument(json, lookupIn(doc, { controllerOnly: true }), { purposes: ['assertionMethod'] }))
  const signatureValid = signature.code === 'OK'
  return {
    signature,
    signatureValid,
    credentialIds: credentials.map((c) => c.id),
    credentials: signatureValid ? credentials : [],
  }
}
