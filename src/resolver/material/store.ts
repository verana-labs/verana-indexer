import { type DidEvaluation, type EvaluationResult, evaluateDid, type RecordState, type VtjscRecord } from './evaluate'
import { type FetchFn, MaterialFetcher } from './fetcher'
import {
  type FetchRecord,
  type InForce,
  inForce,
  type ResourceKind,
  type ResourceReader,
  type ResourceState,
} from './types'

// What the resolver keeps of the material. The database implements it with the tables of the resolver migration.
export interface MaterialStore {
  // the fetches of a URL as a resource of one kind at or before a block, as their sum
  resourceStateAt(url: string, kind: ResourceKind, height: number): Promise<ResourceState>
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
  store: Pick<MaterialStore, 'resourceStateAt' | 'blockTimeNs'>,
  height: number
): ResourceReader {
  return {
    inForce: async (url, kind): Promise<InForce> => inForce(await store.resourceStateAt(url, kind, height)),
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
}

// The fetcher of a block: a URL starts from what was stored before the block
export function blockFetcher(
  store: Pick<MaterialStore, 'resourceStateAt'> & Partial<Pick<MaterialStore, 'blockTimeNs'>>,
  height: number,
  s: BlockFetchSettings
) {
  return new MaterialFetcher({
    height,
    timeOfHeight: store.blockTimeNs ? (h) => (store.blockTimeNs as MaterialStore['blockTimeNs'])(h) : undefined,
    fetch: s.fetch,
    state: (url, kind, drained) => store.resourceStateAt(url, kind, drained ? height : height - 1),
    concurrency: s.concurrency,
    perHost: s.perHost,
    didBudgetMs: s.didBudgetMs,
    now: s.now,
    flush: s.flush,
    flushBytes: s.flushBytes,
  })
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
  return result
}
