import { asArray, isObject } from './canonical'
import type { LookupKey, VerificationMethod } from './proof'
import { type VerificationMethodRef, verificationMethodRef } from './vm_digest'

export interface DidService {
  id: string
  type: string | string[]
  serviceEndpoint: unknown
}

export interface LinkedVpService {
  // id as the document gives it, and the fragment after the '#'
  id: string
  fragment: string
  endpoints: string[]
}

export interface ParsedDidDocument {
  id: string
  controllers: string[]
  methods: Map<string, VerificationMethod>
  relationships: { authentication: Set<string> }
  // the verification methods listed under `assertionMethod`, in its order, each once (IDX-VT-EVAL-12)
  assertionMethods: { ref: VerificationMethodRef; vm: VerificationMethod }[]
  // every service entry that is not a LinkedVerifiablePresentation, verbatim
  services: DidService[]
  linkedVps: LinkedVpService[]
}

const LINKED_VP = 'LinkedVerifiablePresentation'

const SCHEME = /^[a-z][a-z0-9+.-]*:/i

// A reference of the document in absolute form; null for a relative reference a DID URL cannot resolve
function resolveReference(docId: string, ref: string): string | null {
  if (ref.startsWith('#') || ref.startsWith('?')) return `${docId}${ref}`
  return SCHEME.test(ref) ? ref : null
}

const absolute = (docId: string, ref: string): string => resolveReference(docId, ref) ?? ref

const RELATIONSHIPS = [
  'authentication',
  'assertionMethod',
  'keyAgreement',
  'capabilityInvocation',
  'capabilityDelegation',
]

// The method as published (the key of a stored proof is its digest) and as the proof code reads it
function readMethod(
  docId: string,
  value: unknown
): { vm: VerificationMethod; ref: VerificationMethodRef | null } | null {
  if (!isObject(value) || typeof value.id !== 'string') return null
  const id = absolute(docId, value.id)
  const ref = verificationMethodRef(value, id)
  const vm: VerificationMethod = { ...(value as Record<string, unknown>), id }
  if (typeof vm.controller !== 'string') vm.controller = docId
  if (ref) vm.digestSri = ref.digestSri
  return { vm, ref }
}

// The DID Document in the bytes fetched for `did`; null when they are not one for that DID
export function parseDidDocument(bytes: Uint8Array | string, did: string): ParsedDidDocument | null {
  let json: unknown
  try {
    json = JSON.parse(typeof bytes === 'string' ? bytes : new TextDecoder('utf-8', { fatal: true }).decode(bytes))
  } catch {
    return null
  }
  if (!isObject(json) || json.id !== did) return null
  // every verification method of the document: its own entries, then those embedded in a relationship
  const methods = new Map<string, VerificationMethod>()
  const refs = new Map<string, VerificationMethodRef | null>()
  const take = (entry: unknown): void => {
    const read = readMethod(did, entry)
    if (read && !methods.has(read.vm.id)) {
      methods.set(read.vm.id, read.vm)
      refs.set(read.vm.id, read.ref)
    }
  }
  for (const entry of asArray(json.verificationMethod)) take(entry)
  for (const name of RELATIONSHIPS) for (const entry of asArray(json[name])) take(entry)

  const authentication = new Set<string>()
  for (const entry of asArray(json.authentication)) {
    const id = typeof entry === 'string' ? resolveReference(did, entry) : readMethod(did, entry)?.vm.id
    if (id) authentication.add(id)
  }
  const assertionMethods: ParsedDidDocument['assertionMethods'] = []
  const listed = new Set<string>()
  for (const entry of asArray(json.assertionMethod)) {
    let vm: VerificationMethod | undefined
    let ref: VerificationMethodRef | null | undefined
    if (typeof entry === 'string') {
      const id = resolveReference(did, entry)
      vm = id === null ? undefined : methods.get(id)
      ref = id === null ? undefined : refs.get(id)
    } else {
      const read = readMethod(did, entry)
      vm = read?.vm
      ref = read?.ref
    }
    if (!vm || !ref) continue
    const key = `${ref.id}\u0000${ref.digestSri}`
    if (listed.has(key)) continue
    listed.add(key)
    assertionMethods.push({ ref, vm })
  }
  const services: DidService[] = []
  const linkedVps: LinkedVpService[] = []
  for (const entry of asArray(json.service)) {
    if (!isObject(entry) || typeof entry.id !== 'string') continue
    const types = asArray(entry.type).filter((t): t is string => typeof t === 'string')
    if (types.includes(LINKED_VP)) {
      const hash = entry.id.indexOf('#')
      const fragment = hash < 0 ? '' : entry.id.slice(hash)
      linkedVps.push({
        id: entry.id,
        fragment,
        endpoints: asArray(entry.serviceEndpoint as unknown).filter((e): e is string => typeof e === 'string'),
      })
      // an entry whose fragment is not a credential presentation's is not read, and `services` returns it
      if (CREDENTIAL_VP.test(fragment)) continue
    }
    services.push({
      id: entry.id,
      type: Array.isArray(entry.type) ? types : (types[0] ?? ''),
      serviceEndpoint: entry.serviceEndpoint,
    })
  }
  return {
    id: did,
    controllers: asArray(json.controller as unknown).filter((c): c is string => typeof c === 'string'),
    methods,
    relationships: { authentication },
    assertionMethods,
    services,
    linkedVps,
  }
}

const CREDENTIAL_VP = /^#vpr-schemas-.*-vtc-vp$/

// The entries whose presentations carry the DID's credentials
export const credentialLinkedVps = (doc: ParsedDidDocument): LinkedVpService[] =>
  doc.linkedVps.filter((s) => CREDENTIAL_VP.test(s.fragment))

// Keys the DID Document lists for a proof purpose; a key whose controller is another DID is not the document's own
export function lookupIn(doc: ParsedDidDocument, opts: { controllerOnly?: boolean } = {}): LookupKey {
  return (reference, purpose) => {
    const vmId = absolute(doc.id, reference)
    let vm: VerificationMethod | undefined
    if (purpose === 'assertionMethod') vm = doc.assertionMethods.find((m) => m.ref.id === vmId)?.vm
    else if (purpose === 'authentication' && doc.relationships.authentication.has(vmId)) vm = doc.methods.get(vmId)
    if (!vm) return undefined
    if (opts.controllerOnly && vm.controller !== doc.id && !doc.controllers.includes(vm.controller ?? ''))
      return undefined
    return vm
  }
}
