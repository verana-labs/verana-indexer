import type { ActivityItem, Db, Trx } from '../core/types'
import { eventKey, STREAM_SOURCES } from './stream/sources'

export const WORK_KIND = {
  // fetch the material of a DID, then re-evaluate it
  FETCH_DID: 'FETCH_DID',
  // fetch the Ecosystem DID of an ecosystem and the VTJSCs its results reference
  FETCH_ECOSYSTEM: 'FETCH_ECOSYSTEM',
  // re-evaluate every DID an entry matches
  REEVALUATE_ENTRY: 'REEVALUATE_ENTRY',
  // compact: every entry the corporation owns
  REEVALUATE_CORPORATION: 'REEVALUATE_CORPORATION',
  // DIDs whose credentials carry the digest
  REEVALUATE_DIGEST: 'REEVALUATE_DIGEST',
  REEVALUATE_ISSUANCE: 'REEVALUATE_ISSUANCE',
  // compact: every DID with no material, at the first block at the tip
  BOOTSTRAP: 'BOOTSTRAP',
  // only record the envelopes of the block
  RECORD_STREAM: 'RECORD_STREAM',
  // the material of an identifier a genesis seeds or opens, fetched at block initial_height
  GENESIS_FETCH_DID: 'GENESIS_FETCH_DID',
  GENESIS_FETCH_ECOSYSTEM: 'GENESIS_FETCH_ECOSYSTEM',
} as const
export type WorkKind = (typeof WORK_KIND)[keyof typeof WORK_KIND]

export const ENTITY = {
  VERIFIABLE_SERVICE: 'VERIFIABLE_SERVICE',
  ECOSYSTEM: 'ECOSYSTEM',
  CORPORATION: 'CORPORATION',
  DIGEST: 'DIGEST',
  DID: 'DID',
  BLOCK: 'BLOCK',
} as const

// What the runner needs beyond the row columns; the event is the trigger of the envelope
export interface WorkPayload {
  // false: a replay, the runner uses stored material only
  fetch: boolean
  module?: string
  type?: string
  txHash?: string | null
  did?: string
  former?: string
  digest?: string
  ecosystemId?: string
  corporationId?: string
  // a bootstrap after blocks this run indexed without it
  replayed?: boolean
}

export interface WorkRow {
  height: number
  kind: WorkKind
  entityType: string
  entityKey: string
  entryId: number | null
  payload: WorkPayload
}

export interface ClassifyInput {
  height: number
  // the block's items, in id order
  items: readonly ActivityItem[]
  // the block is at the tip: material is fetched
  fetch: boolean
  // the first block at the tip since the indexer started
  bootstrap: boolean
  // the bootstrap block is not the first block this run indexed
  replayed?: boolean
}

const asId = (text: string | undefined): number | null => {
  if (text === undefined || !/^[1-9][0-9]*$/.test(text)) return null
  const n = Number(text)
  return Number.isSafeInteger(n) ? n : null
}

interface Ev {
  module: string
  type: string
  txHash: string | null
  attrs: Record<string, string>
}

// Events of the trigger table with an accreditation id and no `vs_id` of their own
const ACCREDITATION_EVENTS = new Set([
  'ac/start_onboarding',
  'ac/renew_onboarding',
  'ac/validate_onboarding',
  'ac/withdraw_onboarding_request',
  'ac/create_root_accreditation',
  'ac/self_create_accreditation',
  'ac/set_accreditation_effective_until',
  'ac/revoke_accreditation',
])
const PARTICIPATION_EVENTS = new Set(['ac/slash_participation_trust_deposit', 'ac/set_participation_exclusion'])
const CORPORATION_EVENTS = new Set(['td/slash_trust_deposit', 'td/set_corporation_exclusion'])
const DIGEST_EVENTS = new Set(['di/revoke_digest', 'ac/credential_issuance'])

// One event once, however many items it wrote
function eventsOf(items: readonly ActivityItem[]): Ev[] {
  const seen = new Set<string>()
  const out: Ev[] = []
  for (const item of items) {
    if (item.origin === 'GENESIS' || item.eventModule === null || item.eventType === null) continue
    const key = `${item.eventModule}/${item.eventType}/${item.txHash ?? ''}/${item.msgIndex ?? ''}/${JSON.stringify(item.attributes)}`
    if (seen.has(key)) continue
    seen.add(key)
    out.push({ module: item.eventModule, type: item.eventType, txHash: item.txHash, attrs: item.attributes })
  }
  return out
}

async function accreditationEntries(db: Db, ids: number[]): Promise<Map<number, number>> {
  if (ids.length === 0) return new Map()
  const { rows } = await db.raw(
    'SELECT entry_id, vs_id FROM accreditation_v WHERE valid_to IS NULL AND entry_id = ANY(?::int8[])',
    [ids.map(String)]
  )
  return new Map((rows as { entry_id: string; vs_id: string }[]).map((r) => [Number(r.entry_id), Number(r.vs_id)]))
}

async function indexedDigests(db: Db, digests: string[]): Promise<Set<string>> {
  if (digests.length === 0) return new Set()
  const { rows } = await db.raw('SELECT DISTINCT digest FROM resolver_digest_did WHERE digest = ANY(?::text[])', [
    digests,
  ])
  return new Set((rows as { digest: string }[]).map((r) => r.digest))
}

// A genesis item, or an event of the block (an end-block sweep included), is a source of some change channel
export const hasStreamSource = (items: readonly ActivityItem[]): boolean =>
  items.some((i) => i.origin === 'GENESIS') || eventsOf(items).some((e) => STREAM_SOURCES.has(eventKey(e)))

export const streamRow = (height: number, fetch: boolean): WorkRow => ({
  height,
  kind: WORK_KIND.RECORD_STREAM,
  entityType: ENTITY.BLOCK,
  entityKey: String(height),
  entryId: null,
  payload: { fetch },
})

// The R-EV31 table: the work the events of a block ask of the resolver, in event order.
// Reads the accreditation and the digest index of the block's transaction.
export async function classifyBlock(db: Db, input: ClassifyInput): Promise<WorkRow[]> {
  const { height, fetch } = input
  const rows: WorkRow[] = []
  const at = (ev: Ev) => ({ fetch, module: ev.module, type: ev.type, txHash: ev.txHash })

  if (input.bootstrap) {
    rows.push({
      height,
      kind: WORK_KIND.BOOTSTRAP,
      entityType: ENTITY.DID,
      entityKey: '*',
      entryId: null,
      payload: input.replayed ? { fetch, replayed: true } : { fetch },
    })
  }

  const events = eventsOf(input.items)
  const wanted = events.filter((e) => ACCREDITATION_EVENTS.has(`${e.module}/${e.type}`) && !asId(e.attrs.vs_id))
  const entries = await accreditationEntries(
    db,
    wanted.map((e) => asId(e.attrs.accreditation_id)).filter((id): id is number => id !== null)
  )

  const deferred: Ev[] = []
  for (const ev of events) {
    const key = `${ev.module}/${ev.type}`
    const vsId = asId(ev.attrs.vs_id)
    const entry = (kind: WorkKind, id: number, extra: Partial<WorkPayload> = {}) =>
      rows.push({
        height,
        kind,
        entityType: ENTITY.VERIFIABLE_SERVICE,
        entityKey: String(id),
        entryId: id,
        payload: { ...at(ev), ...extra },
      })
    switch (key) {
      case 'ac/trigger_resolver':
      case 'vs/rotate_verifiable_identifier':
        if (vsId === null) break
        entry(WORK_KIND.FETCH_DID, vsId, { did: ev.attrs.vid, former: ev.attrs.former })
        entry(WORK_KIND.REEVALUATE_ENTRY, vsId)
        break
      case 'co/create_corporation':
      case 'vs/register_verifiable_service':
        if (vsId !== null) entry(WORK_KIND.FETCH_DID, vsId, { did: ev.attrs.vid })
        break
      case 'ec/create_ecosystem':
      case 'ec/update_ecosystem': {
        const ecosystemId = asId(ev.attrs.ecosystem_id)
        if (ecosystemId === null) break
        rows.push({
          height,
          kind: WORK_KIND.FETCH_ECOSYSTEM,
          entityType: ENTITY.ECOSYSTEM,
          entityKey: String(ecosystemId),
          entryId: ecosystemId,
          payload: { ...at(ev), ecosystemId: String(ecosystemId) },
        })
        break
      }
      case 'td/repay_slash': {
        const corporationId = asId(ev.attrs.corporation_id)
        if (vsId !== null) entry(WORK_KIND.REEVALUATE_ENTRY, vsId)
        else if (corporationId !== null) corporation(rows, height, corporationId, at(ev))
        break
      }
      default:
        if (ACCREDITATION_EVENTS.has(key)) {
          const id = vsId ?? entries.get(asId(ev.attrs.accreditation_id) ?? 0) ?? null
          if (id !== null) entry(WORK_KIND.REEVALUATE_ENTRY, id)
        } else if (PARTICIPATION_EVENTS.has(key)) {
          if (vsId !== null) entry(WORK_KIND.REEVALUATE_ENTRY, vsId)
        } else if (CORPORATION_EVENTS.has(key)) {
          const corporationId = asId(ev.attrs.corporation_id)
          if (corporationId !== null) corporation(rows, height, corporationId, at(ev))
        } else if (DIGEST_EVENTS.has(key)) {
          deferred.push(ev)
        }
    }
  }

  if (deferred.length > 0) {
    const digestOf = (ev: Ev) => (ev.type === 'revoke_digest' ? ev.attrs.digest : ev.attrs.credential_digest)
    // a digest nobody carries asks for nothing, unless a fetch at this block can bring it
    const fetched = rows.some((r) => r.kind === WORK_KIND.FETCH_DID || r.kind === WORK_KIND.BOOTSTRAP)
    const known = fetched
      ? null
      : await indexedDigests(
          db,
          deferred.map(digestOf).filter((d): d is string => !!d)
        )
    for (const ev of deferred) {
      const digest = digestOf(ev)
      if (!digest || (known !== null && !known.has(digest))) continue
      rows.push({
        height,
        kind: ev.type === 'revoke_digest' ? WORK_KIND.REEVALUATE_DIGEST : WORK_KIND.REEVALUATE_ISSUANCE,
        entityType: ENTITY.DIGEST,
        entityKey: digest,
        entryId: null,
        payload: { ...at(ev), digest },
      })
    }
  }

  rows.push(...(await genesisRows(db, height, fetch, input.items)))
  return rows
}

function corporation(rows: WorkRow[], height: number, id: number, payload: WorkPayload): void {
  rows.push({
    height,
    kind: WORK_KIND.REEVALUATE_CORPORATION,
    entityType: ENTITY.CORPORATION,
    entityKey: String(id),
    entryId: id,
    payload: { ...payload, corporationId: String(id) },
  })
}

// A genesis at the block fetches the material of every identifier it seeds (a first genesis, or an export that starts a
// separate index) or opens (restart steps 3 and 4), and of the Ecosystem DID of an ecosystem it seeds or moves: the
// entries whose identifier row was opened at this block
async function genesisRows(db: Db, height: number, fetch: boolean, items: readonly ActivityItem[]): Promise<WorkRow[]> {
  const genesis = items.filter((i) => i.origin === 'GENESIS')
  if (genesis.length === 0) return []
  const vids = new Set<string>()
  const moved = new Set<string>()
  const keysOf = (type: string) => genesis.filter((i) => i.entityType === type).map((i) => i.entityKey)
  const services = keysOf(ENTITY.VERIFIABLE_SERVICE).filter((k) => asId(k) !== null)
  const ecosystems = keysOf(ENTITY.ECOSYSTEM).filter((k) => asId(k) !== null)
  if (services.length > 0) {
    const { rows } = await db.raw(
      'SELECT vs_id, vid FROM vid_history WHERE vs_id = ANY(?::int8[]) AND acquired_height = ?::int8',
      [services, String(height)]
    )
    for (const r of rows as { vs_id: string; vid: string }[]) vids.add(`${r.vs_id}/${r.vid}`)
  }
  if (ecosystems.length > 0) {
    const { rows } = await db.raw(
      'SELECT ecosystem_id, vs_id FROM ecosystem_vs_history WHERE ecosystem_id = ANY(?::int8[]) AND from_height = ?::int8',
      [ecosystems, String(height)]
    )
    for (const r of rows as { ecosystem_id: string; vs_id: string }[]) moved.add(`${r.ecosystem_id}/${r.vs_id}`)
  }
  const out: WorkRow[] = []
  for (const item of genesis) {
    const id = asId(item.entityKey)
    if (id === null) continue
    const vid = item.changes.vid
    if (item.entityType === ENTITY.VERIFIABLE_SERVICE && typeof vid === 'string' && vids.has(`${id}/${vid}`)) {
      out.push({
        height,
        kind: WORK_KIND.GENESIS_FETCH_DID,
        entityType: ENTITY.VERIFIABLE_SERVICE,
        entityKey: item.entityKey,
        entryId: id,
        payload: { fetch, did: vid },
      })
    } else if (
      item.entityType === ENTITY.ECOSYSTEM &&
      typeof item.changes.vs_id === 'string' &&
      moved.has(`${id}/${item.changes.vs_id}`)
    ) {
      out.push({
        height,
        kind: WORK_KIND.GENESIS_FETCH_ECOSYSTEM,
        entityType: ENTITY.ECOSYSTEM,
        entityKey: item.entityKey,
        entryId: id,
        payload: { fetch, ecosystemId: item.entityKey },
      })
    }
  }
  return out
}

const CHUNK = 500

// `done` rows need no phase 2: a replay with no stored material has nothing to fetch or read, and a stream row is
// recorded by the batch commit
export async function writeWork(trx: Trx, rows: readonly WorkRow[], done: boolean): Promise<void> {
  for (let at = 0; at < rows.length; at += CHUNK) {
    await trx('resolver_work').insert(
      rows.slice(at, at + CHUNK).map((r) => ({
        height: String(r.height),
        kind: r.kind,
        entity_type: r.entityType,
        entity_key: r.entityKey,
        entry_id: r.entryId === null ? null : String(r.entryId),
        payload: JSON.stringify(r.payload),
        done,
        done_height: done ? String(r.height) : null,
      }))
    )
  }
}
