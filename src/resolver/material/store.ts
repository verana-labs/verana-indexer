import { type DidEvaluation, type EvaluationResult, evaluateDid, type RecordState, type VtjscRecord } from './evaluate'
import { type FetchFn, MaterialFetcher } from './fetcher'
import {
  type FetchRecord,
  type InForce,
  inForce,
  type ResourceKind,
  type ResourceReader,
  type ResourceState,
  withMismatches,
} from './types'

// What the resolver keeps of the material. The database implements it with the tables of the resolver migration.
export interface MaterialStore {
  // the fetches of a URL as a resource of one kind at or before a block, as their sum; with `from`, only those made at
  // or after that block
  resourceStateAt(url: string, kind: ResourceKind, height: number, from?: number): Promise<ResourceState>
  // the block of the latest drop of a presentation by a DID at or before a block; null when it dropped none
  presentationFloor(did: string, url: string, height: number): Promise<number | null>
  saveDroppedPresentations(height: number, did: string, urls: readonly string[]): Promise<void>
  // the blocks, at or before a block, where a DID fetched a DID Document that is not its own
  mismatchesOf(did: string, url: string, height: number): Promise<number[]>
  saveMismatches(height: number, rows: readonly { did: string; url: string }[]): Promise<void>
  // the time of a block, in nanoseconds
  blockTimeNs(height: number): Promise<bigint | null>
  saveFetches(records: readonly FetchRecord[]): Promise<void>
  // the own evaluation in force at a block
  evaluationAt(did: string, height: number): Promise<DidEvaluation | null>
  // a new version in force from `height`
  saveEvaluation(height: number, evaluation: DidEvaluation): Promise<void>
  vtjscRecordAt(url: string, height: number): Promise<VtjscRecord | null>
  saveVtjscRecord(height: number, record: VtjscRecord): Promise<void>
}

// The material in force at a block, as stored
export function storeReader(
  store: Pick<MaterialStore, 'resourceStateAt' | 'presentationFloor' | 'mismatchesOf' | 'blockTimeNs'>,
  height: number
): ResourceReader {
  return {
    inForce: async (url, kind, did): Promise<InForce> => {
      const floor = did !== undefined && kind === 'LINKED_VP' ? await store.presentationFloor(did, url, height) : null
      const state = await store.resourceStateAt(url, kind, height, floor ?? undefined)
      if (did === undefined || kind !== 'DID_DOCUMENT') return inForce(state)
      return inForce(withMismatches(state, await store.mismatchesOf(did, url, height)))
    },
    timeOfHeight: (h) => store.blockTimeNs(h),
  }
}

export interface BlockFetchSettings {
  fetch: FetchFn
  concurrency: number
  perHost: number
  didBudgetMs?: number
  now?: () => number
  flush?: (records: FetchRecord[]) => Promise<void>
  flushBytes?: number
  // the DIDs whose material is fetched at the block
  dids?: readonly string[]
}

// The fetcher of a block: a URL starts from what was stored before the block
export function blockFetcher(
  store: Pick<MaterialStore, 'resourceStateAt' | 'presentationFloor' | 'mismatchesOf'> &
    Partial<Pick<MaterialStore, 'blockTimeNs'>>,
  height: number,
  s: BlockFetchSettings
) {
  return new MaterialFetcher({
    height,
    timeOfHeight: store.blockTimeNs ? (h) => (store.blockTimeNs as MaterialStore['blockTimeNs'])(h) : undefined,
    fetch: s.fetch,
    state: (url, kind, drained, from) => store.resourceStateAt(url, kind, drained ? height : height - 1, from),
    floor: (did, url) => store.presentationFloor(did, url, height - 1),
    mismatches: (did, url) => store.mismatchesOf(did, url, height - 1),
    dids: s.dids,
    concurrency: s.concurrency,
    perHost: s.perHost,
    didBudgetMs: s.didBudgetMs,
    now: s.now,
    flush: s.flush,
    flushBytes: s.flushBytes,
  })
}

// The presentations of `previous` that the DID Document in force no longer references
function droppedBy(previous: DidEvaluation | null, now: DidEvaluation): string[] {
  if (previous === null || now.didDocument.fetchedHeight === null) return []
  const kept = new Set(now.presentations.map((p) => p.endpoint))
  return [...new Set(previous.presentations.map((p) => p.endpoint))].filter((url) => !kept.has(url)).sort()
}

// Re-evaluates a DID at a block from the material in force there and stores a new version only when it changed
export async function reevaluate(
  store: MaterialStore,
  reader: ResourceReader,
  did: string,
  height: number,
  records: RecordState | null = null
): Promise<EvaluationResult> {
  const previous = await store.evaluationAt(did, height)
  const result = await evaluateDid(did, reader, previous, records)
  if (result.changed) await store.saveEvaluation(height, result.evaluation)
  const dropped = droppedBy(previous, result.evaluation)
  if (dropped.length > 0) await store.saveDroppedPresentations(height, did, dropped)
  return result
}
