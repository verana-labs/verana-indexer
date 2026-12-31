import { type FetchLimits, type FetchResult, fetchResource } from '../fetch/transport'
import { parseBody } from './body'
import { isObject, sha256Hex } from './canonical'
import { credentialLinkedVps, type ParsedDidDocument, parseDidDocument } from './did_document'
import { documentUrl, isDid } from './did_web'
import { fetchWebvh, isWebvhLogUrl } from './did_webvh'
import { pace } from './pacer'
import { readPresentation } from './presentation'
import { Scheduler } from './scheduler'
import {
  applyFetch,
  type FetchedCopy,
  type FetchRecord,
  type InForce,
  inForce,
  type ResourceKind,
  type ResourceReader,
  type ResourceState,
  withMismatches,
} from './types'
import { readVtjsc } from './vtjsc'

export type FetchFn = (url: string, limits?: FetchLimits) => Promise<FetchResult>

// The transport of the indexer: https only, no special-purpose address unless the local test network allows it
export const transportFetch =
  (allowPrivate: boolean, allowPrivateHosts: string[] = []): FetchFn =>
  (url, limits) =>
    fetchResource(url, { ...limits, allowPrivate, allowPrivateHosts })

// Fetched bytes held in memory before they are written to the store
export const FLUSH_BYTES = 32 * 1024 * 1024
// What a fetch held in memory takes besides its bodies
export const RECORD_BYTES = 1024

export interface FetcherOptions {
  // the block whose fetches these are
  height: number
  fetch: FetchFn
  // the body limit in force at the block; the default of the transport when absent
  maxBytes?: number
  // the state of a URL as a resource of one kind before this block's fetches, or with them once they were drained;
  // with `from`, only the fetches made at or after that block
  state: (url: string, kind: ResourceKind, drained: boolean, from?: number) => Promise<ResourceState>
  // the block from which the fetches of a presentation count for a DID that dropped it; null when it dropped none
  floor?: (did: string, url: string) => Promise<number | null>
  // the blocks before this one where a DID fetched a DID Document that is not its own
  mismatches?: (did: string, url: string) => Promise<number[]>
  // the DIDs fetched at the block; a DID fetched without being listed counts from its call
  dids?: readonly string[]
  // fetches in flight at once, and per host
  concurrency: number
  perHost: number
  // the time of a block, for a reader of evaluations
  timeOfHeight?: (height: number) => Promise<bigint | null>
  // writes fetches to the store once the bytes held pass `flushBytes`; they are then read back from `state`
  flush?: (records: FetchRecord[]) => Promise<void>
  flushBytes?: number
}

const isJsonObject = (bytes: Uint8Array): boolean => isObject(parseBody(bytes))

// The id of a body that is a DID Document, whichever DID it is the document of
const didDocumentId = (bytes: Uint8Array): string | null => {
  const json = parseBody(bytes)
  return isObject(json) && typeof json.id === 'string' && isDid(json.id) ? json.id : null
}

// a body that is no JSON Schema Credential (nor a presentation carrying one) does not parse as the expected document
const isVtjsc = (bytes: Uint8Array, url: string): boolean => readVtjsc(bytes, url) !== null

const hostOf = (url: string): string => {
  try {
    return new URL(url).host
  } catch {
    return ''
  }
}

export type DidFetchStatus = 'FETCHED' | 'NOT_A_DID' | 'UNSUPPORTED_METHOD'

export interface DidFetch {
  did: string
  status: DidFetchStatus
  documentUrl: string | null
  presentationUrls: string[]
  vtjscUrls: string[]
}

// A URL is a different resource for each kind that names it
const keyOf = (url: string, kind: ResourceKind): string => `${url}\0${kind}`

interface Entry {
  // without the fetch of this block
  before: ResourceState
  state: ResourceState
  record?: FetchRecord
}

// the bytes an entry keeps: its fetch and the earlier copy
const bytesOf = (e: Entry): number =>
  (e.record ? RECORD_BYTES : 0) + (e.record?.ok ? e.record.bytes.length : 0) + (e.before.copy?.bytes.length ?? 0)

// Fetches the material of DIDs at one block. Each URL is fetched once per block and kind, whoever needs it.
export class MaterialFetcher implements ResourceReader {
  private readonly scheduler: Scheduler
  private readonly book = new Map<string, Entry>()
  private readonly entries = new Map<string, Promise<Entry>>()
  // the fetches under way, and those that left no record
  private readonly fetches = new Map<string, Promise<void>>()
  private readonly drained = new Set<string>()
  // the DIDs fetched at this block, by the URL of their DID Document
  private readonly askers = new Map<string, Set<string>>()
  // the DID a DID Document fetched at this block is the document of, by URL
  private readonly documentIds = new Map<string, string>()
  // the DIDs fetched at this block that got the DID Document of another DID, as DID and URL
  private readonly mismatched = new Map<string, { did: string; url: string }>()
  private readonly flushBytes: number
  // the end of the last presentation read: a parsed one can take many times the memory of its bytes
  private reading: Promise<void> = Promise.resolve()
  private held = 0
  private flushing: Promise<number> | null = null

  constructor(private readonly opts: FetcherOptions) {
    this.scheduler = new Scheduler(opts.concurrency, opts.perHost)
    this.flushBytes = opts.flushBytes ?? FLUSH_BYTES
    for (const did of opts.dids ?? []) this.ask(did)
  }

  private ask(did: string): void {
    const mapped = documentUrl(did)
    if (mapped.status !== 'URL') return
    const set = this.askers.get(mapped.url) ?? new Set<string>()
    set.add(did)
    this.askers.set(mapped.url, set)
  }

  // A DID Document of another DID than the ones fetched for its URL leaves the copy in force as it is; with none in
  // force it is kept, as the resource of the URL
  private keepsDocument = (bytes: Uint8Array, url: string, state: ResourceState): boolean => {
    const id = didDocumentId(bytes)
    if (id !== null) this.documentIds.set(url, id)
    return inForce(state).copy === null || (id !== null && this.askers.get(url)?.has(id) === true)
  }

  private entry(url: string, kind: ResourceKind): Promise<Entry> {
    const key = keyOf(url, kind)
    let p = this.entries.get(key)
    if (!p) {
      p = this.opts.state(url, kind, this.drained.has(key)).then((state) => {
        const e: Entry = { before: state, state }
        this.book.set(key, e)
        this.held += bytesOf(e)
        return e
      })
      this.entries.set(key, p)
    }
    return p
  }

  // The state of a resource for a DID: a presentation it dropped counts from the block of the drop, and a DID Document
  // that is another DID's is a failed fetch of the DID
  private async stateFor(e: Entry, url: string, kind: ResourceKind, did?: string): Promise<ResourceState> {
    if (did !== undefined && kind === 'DID_DOCUMENT') {
      const before = (await this.opts.mismatches?.(did, url)) ?? []
      return withMismatches(e.state, this.mismatched.has(`${did}\0${url}`) ? [...before, this.opts.height] : before)
    }
    const floor = did !== undefined && kind === 'LINKED_VP' ? await this.opts.floor?.(did, url) : null
    if (floor === null || floor === undefined) return e.state
    const drained = this.drained.has(keyOf(url, kind))
    const base = await this.opts.state(url, kind, drained, floor)
    return !drained && e.record ? applyFetch(base, e.record) : base
  }

  async inForce(url: string, kind: ResourceKind, did?: string): Promise<InForce> {
    return inForce(await this.stateFor(await this.entry(url, kind), url, kind, did))
  }

  async timeOfHeight(height: number): Promise<bigint | null> {
    return this.opts.timeOfHeight ? this.opts.timeOfHeight(height) : null
  }

  // the DIDs of this block that got the DID Document of another DID, to be stored
  mismatches(): { did: string; url: string }[] {
    return [...this.mismatched.values()].sort((a, b) =>
      a.url === b.url ? (a.did < b.did ? -1 : 1) : a.url < b.url ? -1 : 1
    )
  }

  // the fetches of this block, to be stored
  records(): FetchRecord[] {
    return [...this.book.entries()]
      .filter(([, e]) => e.record !== undefined)
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
      .map(([, e]) => e.record as FetchRecord)
  }

  // The fetches so far, to be stored now: the fetcher forgets them and reads them back from the store if asked again
  drain(): FetchRecord[] {
    const out = this.records()
    this.release(out)
    return out
  }

  private release(records: readonly FetchRecord[]): void {
    for (const r of records) {
      const key = keyOf(r.url, r.kind)
      const e = this.book.get(key)
      if (e) this.held -= bytesOf(e)
      this.drained.add(key)
      this.book.delete(key)
      this.entries.delete(key)
    }
  }

  // Writes the fetches so far to the store when the bytes held pass the threshold; one flush at a time
  private async relieve(): Promise<void> {
    const flush = this.opts.flush
    if (!flush) return
    while (this.held > this.flushBytes) {
      if (!this.flushing) {
        this.flushing = (async () => {
          const out = this.records()
          if (out.length === 0) return 0
          await flush(out)
          this.release(out)
          return out.length
        })().finally(() => {
          this.flushing = null
        })
      }
      if ((await this.flushing) === 0) return
    }
  }

  // The copy of a URL in force, without keeping what had to be read from the store for it
  private async copyOf<T>(
    url: string,
    kind: ResourceKind,
    use: (copy: FetchedCopy | null) => Promise<T>,
    did?: string
  ): Promise<T> {
    const key = keyOf(url, kind)
    const e = await this.entry(url, kind)
    const out = await use(inForce(await this.stateFor(e, url, kind, did)).copy)
    if (e.record === undefined && this.book.get(key) === e) {
      this.held -= bytesOf(e)
      this.book.delete(key)
      this.entries.delete(key)
    }
    return out
  }

  private fetchBytes(url: string, kind: ResourceKind): Promise<FetchResult> {
    const limits = { maxBytes: this.opts.maxBytes }
    return kind === 'DID_DOCUMENT' && isWebvhLogUrl(url)
      ? fetchWebvh(url, this.opts.fetch, limits)
      : this.opts.fetch(url, limits)
  }

  // One fetch of `url` at this block, whoever asks for it. None is left out for the time others take: a resource counts
  // for every DID that names it
  private fetchOnce(
    url: string,
    kind: ResourceKind,
    valid: (bytes: Uint8Array, url: string) => boolean,
    keep: (bytes: Uint8Array, url: string, state: ResourceState) => boolean
  ): Promise<void> {
    const key = keyOf(url, kind)
    const known = this.fetches.get(key)
    if (known) return known
    if (this.drained.has(key) || this.book.get(key)?.record) return Promise.resolve()
    const run = async (): Promise<void> => {
      const height = this.opts.height
      const e = await this.entry(url, kind)
      const result = await this.fetchBytes(url, kind)
      // the bodies that arrive together are read one per turn of the event loop
      await pace()
      let record: FetchRecord | undefined
      if (!result.ok) record = { ok: false, url, kind, height, error: result.code }
      else if (!valid(result.bytes, url)) record = { ok: false, url, kind, height, error: 'UNREACHABLE' }
      else if (keep(result.bytes, url, e.before)) {
        record = {
          ok: true,
          url,
          kind,
          height,
          finalUrl: result.finalUrl,
          contentType: result.contentType,
          bytes: result.bytes,
          sha256: sha256Hex(result.bytes),
        }
      }
      const held = bytesOf(e)
      e.record = record
      e.state = record ? applyFetch(e.before, record) : e.before
      if (this.book.get(key) === e) this.held += bytesOf(e) - held
      await this.relieve()
      if (record) this.fetches.delete(key)
    }
    const p = run()
    this.fetches.set(key, p)
    return p
  }

  // The resources of one level, in parallel. The earlier copy is read once the fetch has its slot, and the slot is kept
  // until the fetch is held or written: only the fetches in flight take memory. A URL already fetched, or under way for
  // another DID, takes no slot
  private async level(
    urls: string[],
    kind: ResourceKind,
    valid: (b: Uint8Array, url: string) => boolean,
    keep: (bytes: Uint8Array, url: string, state: ResourceState) => boolean = () => true
  ): Promise<void> {
    const joined: Promise<void>[] = []
    const join = (url: string): boolean => {
      const known = this.fetches.get(keyOf(url, kind))
      if (known) joined.push(known)
      return known !== undefined
    }
    const left = urls.filter((url) => {
      const key = keyOf(url, kind)
      return !join(url) && !this.drained.has(key) && !this.book.get(key)?.record
    })
    const own = this.scheduler.each(left, hostOf, async (url) => {
      if (!join(url)) await this.fetchOnce(url, kind, valid, keep)
    })
    await Promise.all([own, ...joined])
    await Promise.all(joined)
  }

  // The VTJSCs the credentials of a DID's presentations name, read once no other DID's are; the DID Document is parsed
  // again, so that none is held while the presentations are fetched
  private vtjscsOf(urls: string[], docUrl: string, did: string): Promise<string[]> {
    const out = this.reading.then(async () => {
      const doc = await this.documentIn(docUrl, did)
      const named = new Set<string>()
      if (!doc) return []
      for (const url of urls) {
        await pace()
        await this.copyOf(
          url,
          'LINKED_VP',
          async (copy) => {
            const read = copy ? await readPresentation(copy.bytes, doc) : null
            for (const c of read?.credentials ?? []) if (c.vtjscUrl !== null) named.add(c.vtjscUrl)
          },
          did
        )
      }
      return [...named].sort()
    })
    this.reading = out.then(
      () => undefined,
      () => undefined
    )
    return out
  }

  private async linkedIn(url: string, did: string): Promise<string[]> {
    const doc = await this.documentIn(url, did)
    return doc ? [...new Set(credentialLinkedVps(doc).flatMap((s) => s.endpoints))] : []
  }

  // The material of a DID: its DID Document, the presentations it links, the VTJSCs they reference (FETCH-6)
  async fetchDid(did: string): Promise<DidFetch> {
    const mapped = documentUrl(did)
    const none = (status: DidFetchStatus): DidFetch => ({
      did,
      status,
      documentUrl: null,
      presentationUrls: [],
      vtjscUrls: [],
    })
    if (mapped.status === 'NOT_A_DID') return none('NOT_A_DID')
    if (mapped.status === 'UNSUPPORTED') return none('UNSUPPORTED_METHOD')
    this.ask(did)
    await this.level([mapped.url], 'DID_DOCUMENT', (b) => didDocumentId(b) !== null, this.keepsDocument)
    const id = this.documentIds.get(mapped.url)
    if (id !== undefined && id !== did) this.mismatched.set(`${did}\0${mapped.url}`, { did, url: mapped.url })
    const out: DidFetch = {
      did,
      status: 'FETCHED',
      documentUrl: mapped.url,
      presentationUrls: await this.linkedIn(mapped.url, did),
      vtjscUrls: [],
    }
    if (out.presentationUrls.length > 0) {
      await this.level(out.presentationUrls, 'LINKED_VP', isJsonObject)
      out.vtjscUrls = await this.vtjscsOf(out.presentationUrls, mapped.url, did)
      await this.level(out.vtjscUrls, 'VTJSC', isVtjsc)
    }
    return out
  }

  // VTJSCs fetched again for an Ecosystem DID
  async fetchVtjscs(urls: string[]): Promise<void> {
    await this.level([...new Set(urls)].sort(), 'VTJSC', isVtjsc)
  }

  private async documentIn(url: string, did: string): Promise<ParsedDidDocument | null> {
    const copy = (await this.inForce(url, 'DID_DOCUMENT', did)).copy
    return copy ? parseDidDocument(copy.bytes, did) : null
  }
}
