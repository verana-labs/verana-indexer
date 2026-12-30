import type { Db, Trx } from '../core/types'
import { toRowNumber } from '../core/types'
import { CREDENTIAL_SCHEMA_JSON, jsonSchemaOf } from '../modules/cs/json_store'
import { type CarriedCredential, keepConformance } from './conformance_store'
import { qualifiesForListing } from './eval/vtjscs'
import { jcs } from './material/canonical'
import { DbMaterialStore } from './material/db_store'
import { documentUrl } from './material/did_web'
import { type VtjscRecord, vtjscRecord } from './material/evaluate'
import { type DidFetch, type FetchFn, transportFetch } from './material/fetcher'
import { OPEN_PER_SLOT } from './material/scheduler'
import { blockFetcher, reevaluate, storeReader } from './material/store'
import type { FetchRecord } from './material/types'
import { dbRecordState } from './record_state'
import type { FetchWave, Outcome, ResolverHooks, StoredWork, Target, WorkContext } from './runner'
import { listingWorldAt } from './state/listing_world'
import { recordEnvelopes } from './stream/store'
import { WORK_KIND } from './work'

export interface MaterialWave extends FetchWave {
  // every fetch of the block, written in the commit
  records: FetchRecord[]
  // the DIDs that got the DID Document of another DID, written in the commit
  mismatches: { did: string; url: string }[]
  // the DIDs whose material was fetched, ascending
  dids: string[]
  // the DIDs the wave tried, ascending
  attempted: string[]
  // every VTJSC the wave fetched, ascending
  vtjscUrls: string[]
}

export interface MaterialSettings {
  fetch: FetchFn
  concurrency: number
  perHost: number
  now?: () => number
  // DIDs fetched per round
  chunk?: number
  // bytes of bodies held before they are written ahead of the commit
  flushBytes?: number
}

export const materialSettings = (s: {
  allowPrivate: boolean
  allowPrivateHosts?: string[]
  fetchConcurrency: number
  fetchPerHost: number
}): MaterialSettings => ({
  fetch: transportFetch(s.allowPrivate, s.allowPrivateHosts),
  concurrency: s.fetchConcurrency,
  perHost: s.fetchPerHost,
})

type Row = Record<string, unknown>

const FETCH_DID_KINDS: string[] = [WORK_KIND.FETCH_DID, WORK_KIND.GENESIS_FETCH_DID]
const FETCH_ECOSYSTEM_KINDS: string[] = [WORK_KIND.FETCH_ECOSYSTEM, WORK_KIND.GENESIS_FETCH_ECOSYSTEM]

// The identifiers of an entry the block's time matches: the open one and the former ones in their window
async function identifiersOf(db: Db, vsIds: readonly number[], height: number): Promise<Target[]> {
  if (vsIds.length === 0) return []
  const block = (await db('blocks').where('height', String(height)).first('time_ns')) as Row | undefined
  const time = block ? String(block.time_ns) : null
  const { rows } = await db.raw(
    `SELECT vs_id, vid FROM vid_history
     WHERE vs_id = ANY(?::int8[]) AND (replaced_at IS NULL OR (?::int8 IS NOT NULL AND transition_until > ?::int8))`,
    [vsIds.map(String), time, time]
  )
  return (rows as Row[]).map((r) => ({ did: r.vid as string, vsId: toRowNumber(r.vs_id as string) }))
}

// Every entry a DID is the identifier of
async function entriesOf(db: Db, dids: readonly string[], height: number): Promise<Target[]> {
  if (dids.length === 0) return []
  const { rows } = await db.raw('SELECT DISTINCT vs_id FROM vid_history WHERE vid = ANY(?::text[])', [[...dids]])
  const ids = (rows as Row[]).map((r) => toRowNumber(r.vs_id as string))
  const wanted = new Set(dids)
  return (await identifiersOf(db, ids, height)).filter((t) => wanted.has(t.did))
}

// The current identifier of the entry that owns an Ecosystem
async function ecosystemDid(db: Db, ecosystemId: number): Promise<string | null> {
  const row = (await db('ecosystem_v as e')
    .join('vid_history as h', 'h.vs_id', 'e.vs_id')
    .where('e.entry_id', String(ecosystemId))
    .whereNull('e.valid_to')
    .whereNull('h.replaced_at')
    .first('h.vid')) as Row | undefined
  return row ? (row.vid as string) : null
}

// DIDs that are the identifier of an entry and whose current evaluation has no fetched DID Document, or that have none
async function noMaterial(db: Db): Promise<string[]> {
  const { rows } = await db.raw(
    `SELECT DISTINCT h.vid FROM vid_history h
     WHERE h.replaced_at IS NULL AND NOT EXISTS (
       SELECT 1 FROM did_evaluation_v e
       WHERE e.did = h.vid AND e.valid_to IS NULL AND e.did_document_fetched_height IS NOT NULL)
     ORDER BY h.vid`
  )
  return (rows as Row[]).map((r) => r.vid as string)
}

async function vprIdOf(db: Db): Promise<string> {
  const state = (await db('indexer_state').where('id', 1).first('vpr_id')) as Row | undefined
  return (state?.vpr_id as string | null) ?? ''
}

// `vs_max_document_size` in force at the block; undefined while it is null
async function maxDocumentSize(db: Db, height: number): Promise<number | undefined> {
  const row = (await db('module_params_vs_v')
    .where('valid_from', '<=', String(height))
    .where((q) => q.whereNull('valid_to').orWhere('valid_to', '>', String(height)))
    .orderBy('valid_from', 'desc')
    .first('vs_max_document_size')) as Row | undefined
  const size = row?.vs_max_document_size
  return size === null || size === undefined ? undefined : Number(size)
}

// Whether the schema exists in the state at the end of the block
async function schemaExists(db: Db, height: number, schemaId: number): Promise<boolean> {
  const row = await db('credential_schema_v')
    .where('entry_id', String(schemaId))
    .where('valid_from', '<=', String(height))
    .first('entry_id')
  return row !== undefined
}

// The VTJSCs a credential result of the Ecosystems owned through `did` references
async function ecosystemVtjscs(db: Db, dids: readonly string[], vprId: string): Promise<string[]> {
  if (dids.length === 0) return []
  const { rows } = await db.raw(
    `SELECT DISTINCT r.url FROM ecosystem_v e
     JOIN vid_history h ON h.vs_id = e.vs_id AND h.replaced_at IS NULL
     JOIN credential_schema_v s ON s.ecosystem_id = e.entry_id AND s.valid_to IS NULL
     JOIN vtjsc_record_v r ON r.vpr_ref = ? || s.entry_id::text AND r.valid_to IS NULL AND r.resolves
     WHERE e.valid_to IS NULL AND h.vid = ANY(?::text[])
       AND EXISTS (
         SELECT 1 FROM resolver_vtjsc_did d
         JOIN did_evaluation_v ev ON ev.did = d.did AND ev.valid_from = d.eval_from AND ev.valid_to IS NULL
         WHERE d.url_digest = r.url_digest AND d.url = r.url)
     ORDER BY r.url`,
    [`vpr:verana:${vprId}:cs:`, [...dids]]
  )
  return (rows as Row[]).map((r) => r.url as string)
}

async function digestDids(db: Db, digest: string): Promise<string[]> {
  const { rows } = await db.raw(
    `SELECT DISTINCT d.did FROM resolver_digest_did d
     JOIN did_evaluation_v e ON e.did = d.did AND e.valid_from = d.eval_from AND e.valid_to IS NULL
     WHERE d.digest = ?`,
    [digest]
  )
  return (rows as Row[]).map((r) => r.did as string)
}

// Check 3 of the credentials in force that named a schema before the block created it
async function checkNamedEarlier(trx: Trx, height: number): Promise<void> {
  const created = (await trx(CREDENTIAL_SCHEMA_JSON)
    .where('created_height', String(height))
    .pluck('schema_id')) as string[]
  for (const id of created) {
    const { rows } = await trx.raw(
      `SELECT c.did, c.eval_from, c.ord FROM did_credential c
       JOIN did_evaluation_v e ON e.did = c.did AND e.valid_from = c.eval_from AND e.valid_to IS NULL
       WHERE c.vtjsc_schema_id = ?`,
      [id]
    )
    if (rows.length === 0) continue
    const jsonSchema = (await jsonSchemaOf(trx, toRowNumber(id), height)) as string
    // the documents are read one at a time
    for (const { did, eval_from, ord } of rows as Row[]) {
      const credential: CarriedCredential = await trx('did_credential')
        .where({ did, eval_from, ord })
        .first('identity_sha256 as identity', trx.raw("detail->'document' AS document"))
      await keepConformance(trx, jsonSchema, credential)
    }
  }
}

const live = (work: readonly StoredWork[]) => work.filter((w) => w.payload.fetch)

// The DIDs the block's work fetches the material of
async function didsToFetch(db: Db, work: readonly StoredWork[]): Promise<string[]> {
  const dids = new Set<string>()
  for (const w of live(work)) {
    if (FETCH_DID_KINDS.includes(w.kind)) {
      if (w.payload.did) dids.add(w.payload.did)
    } else if (FETCH_ECOSYSTEM_KINDS.includes(w.kind)) {
      const did = w.entryId === null ? null : await ecosystemDid(db, w.entryId)
      if (did) dids.add(did)
    } else if (w.kind === WORK_KIND.BOOTSTRAP) {
      for (const did of await noMaterial(db)) dids.add(did)
    }
  }
  return [...dids].sort()
}

// What the run that stored the artifacts fetched for the replayed work of a block: the DIDs it has a DID Document of at the block
// and the VTJSCs stored at it
async function storedWave(db: Db, height: number, work: readonly StoredWork[]): Promise<MaterialWave> {
  const replayed = work.filter((w) => !w.payload.fetch)
  const none: MaterialWave = { fetchedDids: 0, records: [], mismatches: [], dids: [], attempted: [], vtjscUrls: [] }
  if (!replayed.some((w) => FETCH_DID_KINDS.includes(w.kind) || FETCH_ECOSYSTEM_KINDS.includes(w.kind))) return none
  const rows = (await db('resolver_artifact').where('fetched_height', String(height)).select('url', 'kind')) as Row[]
  const mismatched = (await db('resolver_did_mismatch').where('height', String(height)).select('did', 'url')) as Row[]
  if (rows.length === 0 && mismatched.length === 0) return none
  const documents = new Set(rows.filter((r) => r.kind === 'DID_DOCUMENT').map((r) => r.url as string))
  const mismatchedDids = new Set(mismatched.map((r) => r.did as string))
  const candidates = new Set<string>()
  for (const w of replayed) {
    if (FETCH_DID_KINDS.includes(w.kind)) {
      if (w.payload.did) candidates.add(w.payload.did)
    } else if (FETCH_ECOSYSTEM_KINDS.includes(w.kind) && w.entryId !== null) {
      const did = await ecosystemDid(db, w.entryId)
      if (did) candidates.add(did)
    }
  }
  const dids = [...candidates]
    .filter((did) => {
      const mapped = documentUrl(did)
      return mapped.status === 'URL' && (documents.has(mapped.url) || mismatchedDids.has(did))
    })
    .sort()
  return {
    fetchedDids: dids.length,
    records: [],
    mismatches: [],
    dids,
    attempted: dids,
    vtjscUrls: rows
      .filter((r) => r.kind === 'VTJSC')
      .map((r) => r.url as string)
      .sort(),
  }
}

const union = (a: readonly string[], b: readonly string[]): string[] => [...new Set([...a, ...b])].sort()

// DIDs fetched per round by default; the records of a round are written before the next one starts
const WAVE_CHUNK = 256

// `fn` over the items, at most `limit` at once, results in the order of the items
async function pool<T, R>(items: readonly T[], limit: number, fn: (item: T) => Promise<R>): Promise<R[]> {
  const out = new Array<R>(items.length)
  let next = 0
  const worker = async (): Promise<void> => {
    for (;;) {
      const at = next++
      if (at >= items.length) return
      out[at] = await fn(items[at])
    }
  }
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, worker))
  return out
}

// The ecosystem whose listing condition the copy of a record meets at the end of its fetch block
async function listingBlock(db: Db, height: number, record: VtjscRecord): Promise<{ ecosystemId: string } | null> {
  if (record.vprSchemaId === null) return null
  const schemaId = String(record.vprSchemaId)
  const world = await listingWorldAt(db, height, [schemaId])
  const ecosystemId = world.ecosystemOf(schemaId)
  if (ecosystemId === null) return null
  const version = { schemaId, signerDid: record.signerDid, proofValid: record.proof?.valid ?? null }
  return qualifiesForListing(version, ecosystemId, world) ? { ecosystemId } : null
}

// What a record of a VTJSC holds, for comparing a new one with the stored one
const sameRecord = (a: unknown, b: unknown): boolean => jcs(a as never) === jcs(b as never)

// Phase 2 of a block: the fetches outside any transaction, the writes and re-evaluations inside the commit
export function materialHooks(settings: MaterialSettings): ResolverHooks<MaterialWave> {
  let memo: { height: number; byDid: Map<string, Promise<boolean>> } | null = null

  const liveWave = async (db: Db, height: number, work: readonly StoredWork[]): Promise<MaterialWave> => {
    const dids = await didsToFetch(db, work)
    if (dids.length === 0)
      return { fetchedDids: 0, records: [], mismatches: [], dids: [], attempted: [], vtjscUrls: [] }
    const results: DidFetch[] = []
    const vtjscUrls = new Set<string>()
    // written ahead of the commit: the block is not processed until the commit, and a rerun overwrites them
    const writeAhead = async (done: FetchRecord[]): Promise<void> => {
      for (const r of done) if (r.kind === 'VTJSC') vtjscUrls.add(r.url)
      await db.transaction((trx) => new DbMaterialStore(trx).saveFetches(done, true))
    }
    const maxBytes = await maxDocumentSize(db, height)
    const fetcher = blockFetcher(new DbMaterialStore(db), height, { ...settings, maxBytes, flush: writeAhead, dids })
    const chunk = settings.chunk ?? WAVE_CHUNK
    for (let at = 0; at < dids.length; at += chunk) {
      const open = settings.concurrency * OPEN_PER_SLOT
      results.push(...(await pool(dids.slice(at, at + chunk), open, (d) => fetcher.fetchDid(d))))
      if (at + chunk >= dids.length) break
      await writeAhead(fetcher.drain())
    }
    await fetcher.fetchVtjscs(await ecosystemVtjscs(db, dids, await vprIdOf(db)))
    const records = fetcher.records()
    for (const r of records) if (r.kind === 'VTJSC') vtjscUrls.add(r.url)
    const fetched = results.filter((r) => r.status === 'FETCHED')
    return {
      fetchedDids: fetched.length,
      records,
      mismatches: fetcher.mismatches(),
      dids: fetched.map((r) => r.did).sort(),
      attempted: dids,
      vtjscUrls: [...vtjscUrls].sort(),
    }
  }

  return {
    async fetchWave(db, { height, work }) {
      const live = await liveWave(db, height, work)
      const stored = await storedWave(db, height, work)
      if (stored.fetchedDids === 0 && stored.vtjscUrls.length === 0) return live
      return {
        fetchedDids: live.fetchedDids + stored.fetchedDids,
        records: live.records,
        mismatches: live.mismatches,
        dids: union(live.dids, stored.dids),
        attempted: union(live.attempted, stored.attempted),
        vtjscUrls: union(live.vtjscUrls, stored.vtjscUrls),
      }
    },

    async persist(trx, ctx) {
      memo = { height: ctx.height, byDid: new Map() }
      const store = new DbMaterialStore(trx)
      await store.saveFetches(ctx.fetched.records, true)
      await store.saveMismatches(ctx.height, ctx.fetched.mismatches)
      const urls = ctx.fetched.vtjscUrls
      if (urls.length === 0) return
      const vprId = await vprIdOf(trx)
      const reader = storeReader(store, ctx.height)
      for (const url of urls) {
        const record = await vtjscRecord(url, reader, vprId, (id, at) => schemaExists(trx, at, id))
        const before = await store.vtjscRecordAt(url, ctx.height)
        record.listedFrom = { ...(before?.listedFrom ?? {}) }
        // the condition is read at the block of the copy, which a failed fetch does not replace
        const listedAt = record.fetchedHeight === ctx.height ? await listingBlock(trx, ctx.height, record) : null
        if (listedAt !== null) record.listedFrom[listedAt.ecosystemId] ??= ctx.height
        if (!before || !sameRecord(before, record)) await store.saveVtjscRecord(ctx.height, record)
      }
    },

    async targets(trx, ctx) {
      const { height, work } = ctx
      const out = new Map<string, Target>()
      const add = (t: Target) => out.set(`${t.vsId}/${t.did}`, t)
      const entries: number[] = []
      const corporations: number[] = []
      const digests: string[] = []
      for (const w of work) {
        if (FETCH_DID_KINDS.includes(w.kind)) {
          if (w.payload.did && w.entryId !== null) add({ did: w.payload.did, vsId: w.entryId })
        } else if (w.kind === WORK_KIND.REEVALUATE_ENTRY && w.entryId !== null) entries.push(w.entryId)
        else if (w.kind === WORK_KIND.REEVALUATE_CORPORATION && w.entryId !== null) corporations.push(w.entryId)
        else if (w.kind === WORK_KIND.REEVALUATE_DIGEST || w.kind === WORK_KIND.REEVALUATE_ISSUANCE) {
          digests.push(w.entityKey)
        }
      }
      if (corporations.length > 0) {
        const rows = (await trx('verifiable_service_v')
          .whereIn('corporation_id', corporations.map(String))
          .whereNull('valid_to')
          .select('entry_id')) as Row[]
        for (const r of rows) entries.push(toRowNumber(r.entry_id as string))
      }
      for (const t of await identifiersOf(trx, entries, height)) add(t)
      const dids = new Set<string>(ctx.fetched.attempted)
      for (const digest of digests) for (const did of await digestDids(trx, digest)) dids.add(did)
      for (const t of await entriesOf(trx, [...dids], height)) add(t)
      return [...out.values()]
    },

    async reevaluate(trx, ctx: WorkContext<MaterialWave>, target): Promise<Outcome> {
      if (memo?.height !== ctx.height) memo = { height: ctx.height, byDid: new Map() }
      const current = memo
      let changed = current.byDid.get(target.did)
      if (!changed) {
        const store = new DbMaterialStore(trx)
        changed = reevaluate(
          store,
          storeReader(store, ctx.height),
          target.did,
          ctx.height,
          dbRecordState(trx, ctx.height)
        ).then((r) => r.changed)
        current.byDid.set(target.did, changed)
      }
      return { target, changed: await changed }
    },

    async envelopes(trx, ctx) {
      await checkNamedEarlier(trx, ctx.height)
      await recordEnvelopes(trx, ctx.height, ctx.fetched.dids)
    },

    async stream(trx, height) {
      await checkNamedEarlier(trx, height)
      await recordEnvelopes(trx, height, [])
    },
  }
}
