// Verification of a did:webvh 1.0 log and its witness file, in one pass whose cost grows with their size

import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import { parseBody } from './body'
import { isObject, jcs, parseDateTimeStamp } from './canonical'
import { pace } from './pacer'
import { base58Decode, type Ed25519Key, ed25519KeyOf, publicKeyOf, verifyEd25519 } from './proof'
import { parseWebvhDid, SCID } from './webvh_did'

const METHOD = 'did:webvh:1.0'
const PARAMETERS = new Set([
  'method',
  'scid',
  'updateKeys',
  'nextKeyHashes',
  'witness',
  'watchers',
  'portable',
  'deactivated',
  'ttl',
])
const MAX_TTL = 2 ** 31
const FUTURE_TOLERANCE_MS = 5 * 60_000
const VERSION_TIME = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|\+00:00)$/
const UPDATE_KEY = /^z[1-9A-HJ-NP-Za-km-z]+$/
// an Ed25519 Multikey and signature are never longer, which keeps their decoding cheap
const MULTIKEY = '(z[1-9A-HJ-NP-Za-km-z]{1,64})'
const MAX_SIGNATURE_TEXT = 90
const ENTRY_SIGNER = new RegExp(`^did:key:${MULTIKEY}(#\\1)?$`)
const WITNESS_SIGNER = new RegExp(`^(did:key:${MULTIKEY})#\\2$`)
const WITNESS_ID = new RegExp(`^did:key:${MULTIKEY}$`)

interface WitnessList {
  threshold: number
  ids: string[]
  // the number of the last entry this list governs; 0 when it governs none
  last: number
}

export interface Witnessing {
  // versionId to version number
  versions: Map<string, number>
  lists: WitnessList[]
}

export interface VerifiedLog {
  // the state of the last entry, as published
  document: Record<string, unknown>
  // null when no entry needs witnesses
  witnessing: Witnessing | null
}

class Invalid extends Error {}

function check(ok: unknown): asserts ok {
  if (!ok) throw new Invalid()
}

const sha256 = (text: string): Buffer => createHash('sha256').update(text, 'utf8').digest()

const B58 = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'

// base58btc of the sha-256 multihash of a text: it starts with 0x12, so it has no leading zero digit
function multihash(text: string): string {
  let n = BigInt(`0x1220${sha256(text).toString('hex')}`)
  let out = ''
  while (n > 0n) {
    out = B58[Number(n % 58n)] + out
    n /= 58n
  }
  return out
}

type Keys = Map<string, Ed25519Key | null>

// The Ed25519 key of a Multikey, null for anything else
function ed25519Key(multikey: string, keys: Keys): Ed25519Key | null {
  let key = keys.get(multikey)
  if (key === undefined) {
    const raw = publicKeyOf({ id: '', type: 'Multikey', publicKeyMultibase: multikey })
    key = raw?.type === 'Ed25519' ? ed25519KeyOf(raw.bytes) : null
    keys.set(multikey, key)
  }
  return key
}

// An eddsa-jcs-2022 assertion proof over the document of the given hash, by the given key
function signedBy(proof: Record<string, unknown>, documentHash: Buffer, multikey: string, keys: Keys): boolean {
  const { proofValue, ...options } = proof
  if (options.type !== 'DataIntegrityProof' || options.cryptosuite !== 'eddsa-jcs-2022') return false
  if (options.proofPurpose !== 'assertionMethod') return false
  // the signed documents have no @context for a proof to repeat
  if ('@context' in options) return false
  if (typeof proofValue !== 'string' || proofValue.length > MAX_SIGNATURE_TEXT || proofValue[0] !== 'z') return false
  try {
    const key = ed25519Key(multikey, keys)
    if (!key) return false
    const data = Buffer.concat([sha256(jcs(options)), documentHash])
    return verifyEd25519(base58Decode(proofValue.slice(1)), data, key)
  } catch {
    return false
  }
}

// URL.canParse of Node 22 can refuse a valid URL with characters outside ASCII
function isUrl(text: string): boolean {
  try {
    return Boolean(new URL(text))
  } catch {
    return false
  }
}

async function strings(value: unknown, valid: (s: string) => boolean): Promise<string[]> {
  if (value === null) return []
  check(Array.isArray(value))
  for (const item of value) {
    check(typeof item === 'string' && valid(item))
    await pace()
  }
  return value as string[]
}

// The list a `witness` parameter states; null for {} and for null
async function witnessList(value: unknown, keys: Keys): Promise<WitnessList | null> {
  if (value === null) return null
  check(isObject(value))
  if (Object.keys(value).length === 0) return null
  const { threshold, witnesses } = value
  check(Array.isArray(witnesses) && witnesses.length > 0)
  check(typeof threshold === 'number' && Number.isInteger(threshold) && threshold >= 1)
  const ids = new Set<string>()
  for (const witness of witnesses) {
    check(isObject(witness) && typeof witness.id === 'string')
    const multikey = WITNESS_ID.exec(witness.id)?.[1]
    check(multikey !== undefined && !ids.has(witness.id) && ed25519Key(multikey, keys))
    ids.add(witness.id)
    await pace()
  }
  check(threshold <= ids.size)
  return { threshold, ids: [...ids], last: 0 }
}

// What an entry states; a JSON null is the default value of its parameter
interface Stated {
  updateKeys?: Set<string>
  nextKeyHashes?: Set<string>
  witness?: WitnessList | null
  portable?: boolean
  deactivated?: boolean
  scid?: string
}

async function parametersOf(raw: unknown, first: boolean, keys: Keys): Promise<Stated> {
  check(isObject(raw) && Object.keys(raw).every((k) => PARAMETERS.has(k)))
  const { method, scid, updateKeys, nextKeyHashes, witness, watchers, portable, deactivated, ttl } = raw
  const out: Stated = {}
  if (first) {
    check(method === METHOD && typeof scid === 'string' && SCID.test(scid) && updateKeys !== undefined)
    out.scid = scid
  } else check(scid === undefined && (method === undefined || method === METHOD))
  if (updateKeys !== undefined) out.updateKeys = new Set(await strings(updateKeys, (k) => UPDATE_KEY.test(k)))
  if (nextKeyHashes !== undefined) out.nextKeyHashes = new Set(await strings(nextKeyHashes, () => true))
  if (witness !== undefined) out.witness = await witnessList(witness, keys)
  if (watchers !== undefined) await strings(watchers, isUrl)
  if (portable !== undefined) {
    check(portable === null || typeof portable === 'boolean')
    check(first || portable !== true)
    out.portable = portable === true
  }
  if (deactivated !== undefined) {
    check(deactivated === null || typeof deactivated === 'boolean')
    out.deactivated = deactivated === true
  }
  if (ttl !== undefined && ttl !== null)
    check(typeof ttl === 'number' && Number.isInteger(ttl) && ttl >= 0 && ttl <= MAX_TTL)
  return out
}

interface Instant {
  ns: bigint
  rest: boolean
}

function versionTime(value: unknown, previous: Instant | null, now: number): Instant {
  check(typeof value === 'string' && VERSION_TIME.test(value))
  const t = parseDateTimeStamp(value)
  check(t)
  check(!previous || t.ns > previous.ns || (t.ns === previous.ns && t.rest && !previous.rest))
  const latest = BigInt(now + FUTURE_TOLERANCE_MS) * 1_000_000n
  check(t.ns < latest || (t.ns === latest && !t.rest))
  return t
}

async function walk(bytes: Uint8Array, now: number): Promise<VerifiedLog> {
  const lines = new TextDecoder('utf-8', { fatal: true }).decode(bytes).trim().split('\n')
  const keys: Keys = new Map()
  const versions = new Map<string, number>()
  const lists: WitnessList[] = []
  // the active parameters
  let scid = ''
  let updateKeys = new Set<string>()
  let nextKeyHashes = new Set<string>()
  let witness: WitnessList | null = null
  let portable = false
  let deactivated = false
  let time: Instant | null = null
  let previousId = ''
  let previousDid: string | null = null
  let document: Record<string, unknown> = {}

  for (let i = 0; i < lines.length; i++) {
    await pace()
    const entry = parseBody(lines[i])
    await pace()
    check(isObject(entry) && !deactivated)
    const { proof, ...unsigned } = entry
    const { versionId, state } = unsigned
    check(typeof versionId === 'string' && isObject(state) && Array.isArray(proof) && proof.length > 0)
    const first = i === 0
    const stated = await parametersOf(unsigned.parameters, first, keys)
    if (first) scid = stated.scid as string
    time = versionTime(unsigned.versionTime, time, now)

    const preRotation = !first && nextKeyHashes.size > 0
    if (preRotation) {
      check(stated.updateKeys && stated.nextKeyHashes)
      for (const key of stated.updateKeys) {
        check(nextKeyHashes.has(multihash(key)))
        await pace()
      }
    }
    const signers = first || preRotation ? (stated.updateKeys as Set<string>) : updateKeys

    if (first) {
      const text = JSON.stringify({ ...unsigned, versionId: '{SCID}' })
      await pace()
      const preliminary = JSON.parse(text.split(scid).join('{SCID}'))
      await pace()
      check(multihash(jcs(preliminary)) === scid)
      await pace()
    }
    const linked = jcs({ ...unsigned, versionId: first ? scid : previousId })
    check(versionId === `${i + 1}-${multihash(linked)}`)
    await pace()

    const did = state.id
    check(typeof did === 'string')
    if (did !== previousDid) {
      check(parseWebvhDid(did)?.scid === scid)
      // a rename
      if (!first) {
        check((stated.portable ?? portable) && Array.isArray(state.alsoKnownAs))
        check(state.alsoKnownAs.includes(previousDid))
      }
    }

    const documentHash = sha256(jcs(unsigned))
    for (const p of proof) {
      await pace()
      check(isObject(p) && typeof p.verificationMethod === 'string')
      const multikey = ENTRY_SIGNER.exec(p.verificationMethod)?.[1]
      check(multikey !== undefined && signers.has(multikey) && signedBy(p, documentHash, multikey, keys))
    }

    // a new list takes effect after its entry, unless witnessing was off
    const governing: WitnessList | null = witness ?? stated.witness ?? null
    if (governing) {
      if (governing.last === 0) lists.push(governing)
      governing.last = i + 1
    }
    if (stated.witness !== undefined) witness = stated.witness
    updateKeys = stated.updateKeys ?? updateKeys
    nextKeyHashes = stated.nextKeyHashes ?? nextKeyHashes
    portable = stated.portable ?? portable
    deactivated = stated.deactivated ?? deactivated
    versions.set(versionId, i + 1)
    previousId = versionId
    previousDid = did
    document = state
  }
  check(!deactivated)
  return { document, witnessing: lists.length > 0 ? { versions, lists } : null }
}

// The last state of a log that verifies at the time `now`; null when it does not, or deactivates the DID. The witness
// approvals are checked apart.
export async function verifyLog(bytes: Uint8Array, now: number = Date.now()): Promise<VerifiedLog | null> {
  try {
    return await walk(bytes, now)
  } catch {
    return null
  }
}

async function approved({ versions, lists }: Witnessing, bytes: Uint8Array): Promise<boolean> {
  const file = parseBody(bytes)
  if (!Array.isArray(file)) return false
  await pace()
  const sets: { versionId: string; at: number; proof: unknown[] }[] = []
  for (const set of file) {
    if (!isObject(set) || typeof set.versionId !== 'string' || !Array.isArray(set.proof)) continue
    const at = versions.get(set.versionId)
    if (at !== undefined) sets.push({ versionId: set.versionId, at, proof: set.proof })
  }
  sets.sort((a, b) => b.at - a.at)
  const listed = new Set<string>()
  for (const list of lists) {
    for (const id of list.ids) listed.add(id)
    await pace()
  }
  // the latest entry each witness validly approves: it approves every earlier one
  const latest = new Map<string, number>()
  const keys: Keys = new Map()
  for (const { versionId, at, proof } of sets) {
    const documentHash = sha256(jcs({ versionId }))
    for (const p of proof) {
      await pace()
      if (!isObject(p) || typeof p.verificationMethod !== 'string') continue
      const [, witness, multikey] = WITNESS_SIGNER.exec(p.verificationMethod) ?? []
      if (!listed.has(witness) || latest.has(witness)) continue
      if (signedBy(p, documentHash, multikey, keys)) latest.set(witness, at)
    }
  }
  // the last entry a list governs is the hardest to approve, so it decides for all of them
  for (const list of lists) {
    let count = 0
    for (const id of list.ids) if ((latest.get(id) ?? 0) >= list.last) count++
    if (count < list.threshold) return false
    await pace()
  }
  return true
}

// Whether the witness file approves every entry that needs witnesses
export async function witnessed(witnessing: Witnessing, file: Uint8Array): Promise<boolean> {
  try {
    return await approved(witnessing, file)
  } catch {
    return false
  }
}
