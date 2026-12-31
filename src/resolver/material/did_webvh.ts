import { Buffer } from 'node:buffer'
import type { FetchLimits, FetchResult } from '../fetch/transport'
import type { FetchFn } from './fetcher'
import { parseWebvhDid } from './webvh_did'
import { verifyLog, witnessed } from './webvh_log'

const LOG_FILE = 'did.jsonl'
const WITNESS_FILE = 'did-witness.json'

export const isWebvhLogUrl = (url: string): boolean => url.endsWith(`/${LOG_FILE}`)

// The URL of the log of a did:webvh DID; null when the DID maps to none
export function webvhLogUrl(did: string): string | null {
  const parsed = parseWebvhDid(did)
  if (!parsed) return null
  const port = parsed.port === null ? '' : `:${parsed.port}`
  const path = parsed.path.length === 0 ? '.well-known' : parsed.path.join('/')
  return `https://${parsed.domain}${port}/${path}/${LOG_FILE}`
}

const UNVERIFIABLE: FetchResult = { ok: false, code: 'UNREACHABLE' }

// Fetches the log at `url` and, when an entry is witnessed, the witness file beside it, and verifies them. Both files
// share one deadline and each has the size limit. The bytes of the result are the DID Document of the last entry.
export async function fetchWebvh(url: string, fetch: FetchFn, limits: FetchLimits = {}): Promise<FetchResult> {
  const shared = { ...limits, since: performance.now() }
  const fetched = await fetch(url, shared)
  if (!fetched.ok) return fetched
  const log = await verifyLog(fetched.bytes)
  if (!log) return UNVERIFIABLE
  if (log.witnessing) {
    const file = await fetch(`${url.slice(0, -LOG_FILE.length)}${WITNESS_FILE}`, shared)
    if (!file.ok) return file
    if (!(await witnessed(log.witnessing, file.bytes))) return UNVERIFIABLE
  }
  return {
    ok: true,
    bytes: Buffer.from(JSON.stringify(log.document), 'utf8'),
    finalUrl: fetched.finalUrl,
    contentType: 'application/did+json',
  }
}
