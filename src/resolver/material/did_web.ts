import { webvhLogUrl } from './did_webvh'

// DID syntax (DID Core ABNF): method name, then method-specific id of idchars and colons, not ending in a colon.
const DID = /^did:([a-z0-9]+):((?:[A-Za-z0-9._%-]*:)*[A-Za-z0-9._%-]+)$/
const HOST = /^[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?(:[0-9]{1,5})?$/
const SEGMENT = /^[A-Za-z0-9._~%-]+$/

// a path segment that stays one segment and is not a dot segment, whatever its percent-encoding says
function plainSegment(segment: string): boolean {
  if (!SEGMENT.test(segment)) return false
  try {
    const decoded = decodeURIComponent(segment)
    return decoded !== '.' && decoded !== '..' && !/[/\\]/.test(decoded)
  } catch {
    return false
  }
}

export type DocumentUrl =
  // the https URL of the DID Document of a did:web, of the log of a did:webvh
  | { status: 'URL'; url: string }
  // a DID of a method the indexer does not resolve, or one that maps to no URL: nothing is fetched
  | { status: 'UNSUPPORTED' }
  // not a DID at all
  | { status: 'NOT_A_DID' }

export function isDid(text: string): boolean {
  return DID.test(text)
}

// The DID methods of VT-SIG-1
const METHODS: readonly string[] = ['web', 'webvh']

// Whether a DID is of a method that the indexer resolves; a text that is not a DID is of none
export function methodListed(did: string): boolean {
  return METHODS.includes(DID.exec(did)?.[1] ?? '')
}

export function documentUrl(did: string): DocumentUrl {
  const m = DID.exec(did)
  if (!m) return { status: 'NOT_A_DID' }
  if (m[1] === 'webvh') {
    const url = webvhLogUrl(did)
    return url === null ? { status: 'UNSUPPORTED' } : { status: 'URL', url }
  }
  if (m[1] !== 'web') return { status: 'UNSUPPORTED' }
  const parts = m[2].split(':')
  let host: string
  try {
    host = decodeURIComponent(parts[0])
  } catch {
    return { status: 'UNSUPPORTED' }
  }
  if (!HOST.test(host)) return { status: 'UNSUPPORTED' }
  const port = host.split(':')[1]
  if (port !== undefined && Number(port) > 65535) return { status: 'UNSUPPORTED' }
  const path = parts.slice(1)
  if (!path.every(plainSegment)) return { status: 'UNSUPPORTED' }
  const tail = path.length === 0 ? '/.well-known/did.json' : `/${path.join('/')}/did.json`
  return { status: 'URL', url: `https://${host}${tail}` }
}
