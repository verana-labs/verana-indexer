import { asArray, isObject } from './canonical'
import type { LookupKey, VerificationMethod } from './proof'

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
  relationships: { authentication: Set<string>; assertionMethod: Set<string> }
  // every service entry that is not a LinkedVerifiablePresentation, verbatim
  services: DidService[]
  linkedVps: LinkedVpService[]
}

const LINKED_VP = 'LinkedVerifiablePresentation'

const absolute = (docId: string, ref: string): string => (ref.startsWith('#') ? `${docId}${ref}` : ref)

function readMethod(docId: string, value: unknown): VerificationMethod | null {
  if (!isObject(value) || typeof value.id !== 'string') return null
  const vm: VerificationMethod = { ...(value as Record<string, unknown>), id: absolute(docId, value.id) }
  if (typeof vm.controller !== 'string') vm.controller = docId
  return vm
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
  const methods = new Map<string, VerificationMethod>()
  for (const entry of asArray(json.verificationMethod)) {
    const vm = readMethod(did, entry)
    if (vm) methods.set(vm.id, vm)
  }
  const relation = (name: string): Set<string> => {
    const ids = new Set<string>()
    for (const entry of asArray(json[name])) {
      if (typeof entry === 'string') ids.add(absolute(did, entry))
      else {
        const vm = readMethod(did, entry)
        if (vm) {
          ids.add(vm.id)
          if (!methods.has(vm.id)) methods.set(vm.id, vm)
        }
      }
    }
    return ids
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
    relationships: { authentication: relation('authentication'), assertionMethod: relation('assertionMethod') },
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
    const set =
      purpose === 'authentication'
        ? doc.relationships.authentication
        : purpose === 'assertionMethod'
          ? doc.relationships.assertionMethod
          : null
    if (!set?.has(vmId)) return undefined
    const vm = doc.methods.get(vmId)
    if (!vm) return undefined
    if (opts.controllerOnly && vm.controller !== doc.id && !doc.controllers.includes(vm.controller ?? ''))
      return undefined
    return vm
  }
}
