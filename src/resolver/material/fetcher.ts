import { type FetchResult, fetchResource } from '../fetch/transport'
import { isObject, sha256Hex } from './canonical'
import { credentialLinkedVps, type ParsedDidDocument, parseDidDocument } from './did_document'
import { documentUrl } from './did_web'
import { readPresentation } from './presentation'
import { Scheduler } from './scheduler'
import {
  applyFetch,
  type FetchRecord,
  type InForce,
  inForce,
  type ResourceKind,
  type ResourceReader,
  type ResourceState,
} from './types'
import { readVtjsc } from './vtjsc'

export type FetchFn = (url: string) => Promise<FetchResult>

// The transport of the indexer: https only, no special-purpose address unless the local test network allows it
export const transportFetch =
  (allowPrivate: boolean, allowPrivateHosts: string[] = []): FetchFn =>
  (url) =>
    fetchResource(url, { allowPrivate, allowPrivateHosts })

export const DID_BUDGET_MS = 30_000

export interface FetcherOptions {
  // the block whose fetches these are
  height: number
  fetch: FetchFn
  // the state of a URL before this block's fetches, or with them once they were drained
  state: (url: string, drained: boolean) => Promise<ResourceState>
  // fetches in flight at once, and per host
  concurrency: number
  perHost: number
  // time one DID's material may take once its fetches have started (queueing excluded)
  didBudgetMs?: number
  now?: () => number
  // the time of a block, for a reader of evaluations
  timeOfHeight?: (height: number) => Promise<bigint | null>
}

interface Timed {
  // time from the start of the fetch (a slot taken) to its end
  ms: number
}

const utf8 = new TextDecoder('utf-8', { fatal: true })

const isJsonObject = (bytes: Uint8Array): boolean => {
  try {
    return isObject(JSON.parse(utf8.decode(bytes)))
  } catch {
    return false
  }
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
  // some resources were not fetched because the DID had used its time
  budgetExceeded: boolean
}

// Fetches the material of DIDs at one block. Each URL is fetched once per block, whoever needs it.
export class MaterialFetcher implements ResourceReader {
  private readonly scheduler: Scheduler
  private readonly book = new Map<string, { state: ResourceState; record?: FetchRecord }>()
  private readonly entries = new Map<string, Promise<{ state: ResourceState; record?: FetchRecord }>>()
  private readonly fetches = new Map<string, Promise<Timed>>()
  private readonly drained = new Set<string>()
  private readonly now: () => number
  private readonly budgetMs: number

  constructor(private readonly opts: FetcherOptions) {
    this.scheduler = new Scheduler(opts.concurrency, opts.perHost)
    this.now = opts.now ?? Date.now
    this.budgetMs = opts.didBudgetMs ?? DID_BUDGET_MS
  }

  private entry(url: string): Promise<{ state: ResourceState; record?: FetchRecord }> {
    let p = this.entries.get(url)
    if (!p) {
      p = this.opts.state(url, this.drained.has(url)).then((state) => {
        const e = { state }
        this.book.set(url, e)
        return e
      })
      this.entries.set(url, p)
    }
    return p
  }

  async inForce(url: string): Promise<InForce> {
    return inForce((await this.entry(url)).state)
  }

  async timeOfHeight(height: number): Promise<bigint | null> {
    return this.opts.timeOfHeight ? this.opts.timeOfHeight(height) : null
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
    for (const r of out) {
      this.drained.add(r.url)
      this.book.delete(r.url)
      this.entries.delete(r.url)
    }
    return out
  }

  // One fetch of `url` at this block; a later request for the same URL gets the same outcome.
  private fetchOnce(
    url: string,
    kind: ResourceKind,
    valid: (bytes: Uint8Array, url: string) => boolean,
    skip: boolean
  ): Promise<Timed> {
    const known = this.fetches.get(url)
    if (known) return known
    const run = async (): Promise<Timed> => {
      const e = await this.entry(url)
      const height = this.opts.height
      let record: FetchRecord
      let ms = 0
      if (skip) record = { ok: false, url, kind, height, error: 'TIMEOUT' }
      else {
        const { result, startedAt } = await this.scheduler.run(hostOf(url), async () => {
          const at = this.now()
          return { result: await this.opts.fetch(url), startedAt: at }
        })
        ms = this.now() - startedAt
        if (!result.ok) record = { ok: false, url, kind, height, error: result.code }
        else if (!valid(result.bytes, url)) record = { ok: false, url, kind, height, error: 'UNREACHABLE' }
        else {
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
      }
      e.record = record
      e.state = applyFetch(e.state, record)
      return { ms }
    }
    const p = run()
    this.fetches.set(url, p)
    return p
  }

  // The resources of one level in parallel: the time the level took, and whether it was skipped
  private async level(
    urls: string[],
    kind: ResourceKind,
    valid: (b: Uint8Array, url: string) => boolean,
    used: { ms: number }
  ) {
    const skip = used.ms >= this.budgetMs
    const timed = await Promise.all(urls.map((u) => this.fetchOnce(u, kind, valid, skip)))
    used.ms += Math.max(0, ...timed.map((t) => t.ms))
    return skip && urls.length > 0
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
      budgetExceeded: false,
    })
    if (mapped.status === 'NOT_A_DID') return none('NOT_A_DID')
    if (mapped.status === 'UNSUPPORTED') return none('UNSUPPORTED_METHOD')
    const used = { ms: 0 }
    let exceeded = await this.level([mapped.url], 'DID_DOCUMENT', (b) => parseDidDocument(b, did) !== null, used)
    const doc = await this.documentIn(mapped.url, did)
    const out: DidFetch = {
      did,
      status: 'FETCHED',
      documentUrl: mapped.url,
      presentationUrls: [],
      vtjscUrls: [],
      budgetExceeded: false,
    }
    if (doc) {
      out.presentationUrls = [...new Set(credentialLinkedVps(doc).flatMap((s) => s.endpoints))]
      exceeded = (await this.level(out.presentationUrls, 'LINKED_VP', isJsonObject, used)) || exceeded
      const vtjsc = new Set<string>()
      for (const url of out.presentationUrls) {
        const copy = (await this.inForce(url)).copy
        const read = copy ? readPresentation(copy.bytes, doc) : null
        for (const c of read?.credentials ?? []) if (c.vtjscUrl !== null) vtjsc.add(c.vtjscUrl)
      }
      out.vtjscUrls = [...vtjsc].sort()
      exceeded = (await this.level(out.vtjscUrls, 'VTJSC', isVtjsc, used)) || exceeded
    }
    out.budgetExceeded = exceeded
    return out
  }

  // VTJSCs fetched again for an Ecosystem DID
  async fetchVtjscs(urls: string[]): Promise<void> {
    await this.level([...new Set(urls)].sort(), 'VTJSC', isVtjsc, { ms: 0 })
  }

  private async documentIn(url: string, did: string): Promise<ParsedDidDocument | null> {
    const copy = (await this.inForce(url)).copy
    return copy ? parseDidDocument(copy.bytes, did) : null
  }
}
