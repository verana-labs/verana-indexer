// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Spec-derived regexes, entity tables, per-item checks against the recording, and the QRY-6 selection rules.
import { eventsOf, itemAttributes, type Recording } from './_recording'

export const RE = {
  // E1
  time: /^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{3}|\.[0-9]{6}|\.[0-9]{9})?Z$/,
  // E5
  duration: /^[0-9]+s$/,
  // E7: no sign, no leading zero
  int: /^(0|[1-9][0-9]*)$/,
  id: /^[1-9][0-9]*$/,
  // E11
  dec18: /^[0-9]+\.[0-9]{18}$/,
  // E14
  hash: /^[0-9A-F]{64}$/,
  // E15
  account: /^verana1[02-9ac-hj-np-z]{38,}$/,
  msgType: /^MSG_TYPE_[A-Z0-9_]+$/,
  semver:
    /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?(\+[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$/,
}

export const ORIGINS = ['TX', 'PROPOSAL', 'END_BLOCK', 'GENESIS']

// Spec L973-999
export const ENTITY_TYPES = [
  'VERIFIABLE_SERVICE',
  'CORPORATION',
  'ECOSYSTEM',
  'GOVERNANCE_FRAMEWORK_VERSION',
  'GOVERNANCE_FRAMEWORK_DOCUMENT',
  'ECOSYSTEM_ACCEPTANCE',
  'CREDENTIAL_SCHEMA',
  'ACCREDITATION',
  'PARTICIPATION_TRUST_DEPOSIT',
  'TRUST_DEPOSIT',
  'ECOSYSTEM_BAR',
  'DIGEST',
  'EXCHANGE_RECORD',
  'DELEGATE_AUTHORIZATION',
  'FEE_GRANT',
  'SPONSORSHIP',
  'SPONSOR_FAILURE',
  'EXCHANGE_RATE',
  'EXCHANGE_RATE_AUTHORIZATION',
  'EPOCH',
  'MODULE_PARAMS',
  'NETWORK_GOVERNANCE',
  'GROUP',
  'GROUP_PROPOSAL',
  'VALIDATOR',
]

// L5430-5441: types with a history method of their own, answered 400 by Get Entity History
export const OWN_HISTORY = [
  'VERIFIABLE_SERVICE',
  'CORPORATION',
  'ECOSYSTEM',
  'CREDENTIAL_SCHEMA',
  'ACCREDITATION',
  'TRUST_DEPOSIT',
  'PARTICIPATION_TRUST_DEPOSIT',
  'EXCHANGE_RATE',
]

export const SERVED_HERE = ENTITY_TYPES.filter((t) => !OWN_HISTORY.includes(t))

export const MODULES = ['ac', 'co', 'cs', 'de', 'di', 'ds', 'ec', 'gf', 'td', 'vs', 'xr']

export const BECH32_CHARS = 'qpzry9x8gf2tvdw0s3jn54khce6mua7l'

// Network-scope entity types (S8): linked to no verifiable service entry
export const NETWORK_TYPES = ['MODULE_PARAMS', 'EPOCH', 'NETWORK_GOVERNANCE', 'EXCHANGE_RATE', 'VALIDATOR']

// SDK and poa events carry no module attribute; the indexer sets one of these
const MODULELESS = ['poa', 'group', 'feegrant', 'bank', 'staking', 'slashing']

export function fail(message: string, subject?: unknown): never {
  throw new Error(subject === undefined ? message : `${message}: ${JSON.stringify(subject).slice(0, 600)}`)
}

// A16 and the S5 table: the format of an entity key per type, ids `^[1-9][0-9]*$` (EPOCH starts at 0)
export const ID = '[1-9][0-9]*'
export const ACCT = 'verana1[02-9ac-hj-np-z]+'
export const KEY_RE: Record<string, RegExp> = {
  GOVERNANCE_FRAMEWORK_VERSION: new RegExp(`^${ID}$`),
  GOVERNANCE_FRAMEWORK_DOCUMENT: new RegExp(`^${ID}$`),
  ECOSYSTEM_ACCEPTANCE: new RegExp(`^${ID}/${ID}$`),
  ECOSYSTEM_BAR: new RegExp(`^${ID}/${ID}$`),
  EXCHANGE_RECORD: new RegExp(`^${ID}$`),
  DELEGATE_AUTHORIZATION: new RegExp(`^${ID}/${ACCT}$`),
  FEE_GRANT: new RegExp(`^${ID}/${ACCT}$`),
  SPONSORSHIP: new RegExp(`^${ID}/${ID}$`),
  SPONSOR_FAILURE: new RegExp(`^${ID}$`),
  EXCHANGE_RATE_AUTHORIZATION: new RegExp(`^${ID}/${ACCT}$`),
  EPOCH: /^(0|[1-9][0-9]*)$/,
  MODULE_PARAMS: new RegExp(`^(${MODULES.join('|')})$`),
  NETWORK_GOVERNANCE: /^network$/,
  GROUP: new RegExp(`^${ID}$`),
  GROUP_PROPOSAL: new RegExp(`^${ID}$`),
  VALIDATOR: new RegExp(`^${ACCT}$`),
  DIGEST: /^[A-Za-z0-9+/]+={0,2}$/,
}

const sameJson = (a: unknown, b: unknown): boolean => JSON.stringify(sort(a)) === JSON.stringify(sort(b))
function sort(v: unknown): unknown {
  if (Array.isArray(v)) return v.map(sort)
  if (v && typeof v === 'object') {
    return Object.fromEntries(
      Object.entries(v as Record<string, unknown>)
        .sort(([x], [y]) => (x < y ? -1 : 1))
        .map(([k, x]) => [k, sort(x)])
    )
  }
  return v
}

export { sameJson }

// Checks one ActivityItem (also an IndexerEvent) against the recording of its height (S3, S4, P12, E1-E3, E14, E17)
export function checkItem(item: any, recs: Recording[]): void {
  if (!RE.id.test(item.id)) fail('id', item)
  if (!RE.id.test(item.height)) fail('height', item)
  if (!ORIGINS.includes(item.origin)) fail('origin', item)
  if (!RE.time.test(item.time)) fail('time', item)
  if (!ENTITY_TYPES.includes(item.entity_type)) fail('entity_type', item)
  if (typeof item.entity_key !== 'string' || item.entity_key === '') fail('entity_key', item)
  const rule = KEY_RE[item.entity_type]
  if (rule && !rule.test(item.entity_key)) fail('entity_key format', item)
  if (item.msg_type !== null && !RE.msgType.test(item.msg_type)) fail('msg_type', item)
  if (item.signer !== null && !RE.account.test(item.signer)) fail('signer', item)
  if (item.corporation_id !== null && !RE.id.test(item.corporation_id)) fail('corporation_id', item)
  if (item.proposal_id !== null && !RE.id.test(item.proposal_id)) fail('proposal_id', item)
  if (typeof item.changes !== 'object' || item.changes === null) fail('changes', item)
  if (typeof item.previous !== 'object' || item.previous === null) fail('previous', item)
  if (typeof item.attributes !== 'object' || item.attributes === null) fail('attributes', item)
  if (item.msg_index !== null && !Number.isInteger(item.msg_index)) fail('msg_index', item)

  const height = Number(item.height)
  const rec = recs.find((r) => height >= r.initialHeight && height <= r.lastHeight)
  if (!rec) fail('height outside the recordings', item)

  if (item.origin === 'GENESIS') {
    if (height !== rec.initialHeight) fail('GENESIS item not at the initial height', item)
    if (item.time !== rec.genesisTime) fail('GENESIS time is not genesis_time', item)
    for (const f of ['tx_hash', 'msg_index', 'proposal_id', 'msg', 'msg_type_url', 'msg_type', 'message', 'signer']) {
      if (item[f] !== null) fail(`GENESIS ${f} is not null`, item)
    }
    if (item.corporation_id !== null) fail('GENESIS corporation_id', item)
    if (item.event !== null) fail('GENESIS event', item)
    if (Object.keys(item.attributes).length !== 0) fail('GENESIS attributes', item)
    if (Object.keys(item.previous).length !== 0) fail('GENESIS previous', item)
    return
  }

  const block = rec.block(height)
  if (item.time !== block.time) fail('time is not the block time', { item, expected: block.time })
  if (item.event === null) return
  if (typeof item.event.module !== 'string' || typeof item.event.type !== 'string') fail('event', item)
  const endBlock = item.origin === 'END_BLOCK'
  const found = eventsOf(block).filter((c) => {
    if ((c.where === 'end') !== endBlock) return false
    if (c.event.type !== item.event.type) return false
    if (c.event.module !== null ? c.event.module !== item.event.module : !MODULELESS.includes(item.event.module)) {
      return false
    }
    if (!sameJson(itemAttributes(c.event), item.attributes)) return false
    const mi = c.event.attrs.msg_index
    if ((mi === undefined ? null : Number(mi)) !== item.msg_index) return false
    if (endBlock) return item.tx_hash === null
    return c.tx?.hash === item.tx_hash
  })
  if (found.length === 0) fail('no recorded event matches the item', item)
  if (endBlock) {
    for (const f of ['tx_hash', 'msg_index', 'msg', 'msg_type_url', 'proposal_id', 'signer', 'corporation_id']) {
      if (item[f] !== null) fail(`END_BLOCK ${f} is not null`, item)
    }
  } else if (!RE.hash.test(item.tx_hash)) {
    fail('tx_hash', item)
  }
  if (item.origin === 'PROPOSAL') {
    if (item.proposal_id === null) fail('PROPOSAL without proposal_id', item)
    // events of one proposal message may share every attribute but `msg`: one of them is the item's
    const msgs = found.map((c) => c.event.attrs.msg)
    if (msgs.every((m) => m !== undefined) && !msgs.some((m) => sameJson(item.message, JSON.parse(m as string))))
      fail('PROPOSAL message is not the msg attribute', item)
  }
  if (item.origin === 'TX' && item.proposal_id !== null) fail('TX with proposal_id', item)
}

// Rank of an item inside its block: GENESIS, then transactions, then end-block events (P12, B38)
export function blockRank(item: any, recs: Recording[]): [number, number, number] {
  if (item.origin === 'GENESIS') return [0, 0, 0]
  if (item.origin === 'END_BLOCK') return [2, 0, 0]
  const height = Number(item.height)
  const rec = recs.find((r) => height >= r.initialHeight && height <= r.lastHeight)
  const tx = rec?.block(height).txs.find((t) => t.hash === item.tx_hash)
  return [1, tx?.index ?? -1, item.msg_index === null ? -1 : item.msg_index]
}

export function checkOrder(items: any[], recs: Recording[]): void {
  let prevId = 0n
  let prev: [number, number, number] | null = null
  let prevHeight = 0
  for (const item of items) {
    const id = BigInt(item.id)
    if (id <= prevId) fail('ids are not strictly increasing', item)
    prevId = id
    const h = Number(item.height)
    if (h < prevHeight) fail('heights decrease with id', item)
    const rank = blockRank(item, recs)
    if (h === prevHeight && prev) {
      const less = rank[0] - prev[0] || rank[1] - prev[1] || rank[2] - prev[2]
      if (less < 0) fail('items out of processing order inside a block', item)
    }
    prev = rank
    prevHeight = h
  }
}

// Selection rules of List Indexer Events (L5176-5201, rules 1-4, rulings A3, A4)
export interface Filter {
  vs_ids?: string[]
  vids?: string[]
  corporation_id?: string
  corporation_ids?: string[]
  exchange_ids?: string[]
  accounts?: string[]
  network?: boolean
}

export function select(events: any[], f: Filter): any[] {
  const entryGiven = f.vs_ids !== undefined || f.vids !== undefined
  const corpGiven = f.corporation_id !== undefined || f.corporation_ids !== undefined
  const anyGiven =
    entryGiven || corpGiven || f.exchange_ids !== undefined || f.accounts !== undefined || f.network === true
  if (!anyGiven) return events
  const exch = new Set((f.exchange_ids ?? []).map((x) => x.toLowerCase()))
  const accts = new Set((f.accounts ?? []).map((x) => x.toLowerCase()))
  const corps = [...(f.corporation_id !== undefined ? [f.corporation_id] : []), ...(f.corporation_ids ?? [])]
  return events.filter((e) => {
    const entry = (f.vs_ids ?? []).some((v) => e.vs_ids.includes(v)) || (f.vids ?? []).some((v) => e.vids.includes(v))
    const corp = corps.some((c) => e.corporation_ids.includes(c))
    let hit = false
    if (entryGiven && corpGiven) hit = entry && corp
    else if (entryGiven) hit = entry
    else if (corpGiven) hit = corp
    if (hit) return true
    if (e.exchange_id !== null && exch.has(String(e.exchange_id).toLowerCase())) return true
    if ((e.accounts as string[]).some((a) => accts.has(a))) return true
    return f.network === true && e.network === true
  })
}

export function queryOf(f: Filter): string {
  const parts: string[] = []
  for (const [k, v] of Object.entries(f)) {
    if (v === undefined) continue
    parts.push(`${k}=${Array.isArray(v) ? v.map(encodeURIComponent).join(',') : encodeURIComponent(String(v))}`)
  }
  return parts.join('&')
}

// bech32 (BIP-173) account with the verana prefix from a 20-byte payload derived from n
const GEN = [0x3b6a57b2, 0x26508e6d, 0x1ea119fa, 0x3d4233dd, 0x2a1462b3]
function polymod(values: number[]): number {
  let chk = 1
  for (const v of values) {
    const top = chk >>> 25
    chk = ((chk & 0x1ffffff) << 5) ^ v
    for (let i = 0; i < 5; i++) if ((top >>> i) & 1) chk ^= GEN[i]
  }
  return chk >>> 0
}

export function makeAccount(n: number, hrp = 'verana', size = 20): string {
  const bytes = Array.from({ length: size }, (_, i) => (n * 31 + i * 7 + 1) & 0xff)
  let acc = 0
  let bits = 0
  const data: number[] = []
  for (const b of bytes) {
    acc = ((acc << 8) | b) & 0xfff
    bits += 8
    while (bits >= 5) {
      bits -= 5
      data.push((acc >> bits) & 31)
    }
  }
  if (bits > 0) data.push((acc << (5 - bits)) & 31)
  const hrpExpand = [...hrp]
    .map((c) => c.charCodeAt(0) >> 5)
    .concat(
      [0],
      [...hrp].map((c) => c.charCodeAt(0) & 31)
    )
  const mod = polymod([...hrpExpand, ...data, 0, 0, 0, 0, 0, 0]) ^ 1
  const checksum = Array.from({ length: 6 }, (_, i) => (mod >>> (5 * (5 - i))) & 31)
  return `${hrp}1${[...data, ...checksum].map((d) => BECH32_CHARS[d]).join('')}`
}
