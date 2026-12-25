import type { DidEvaluation, VtjscRecord } from '../../../src/resolver/material/evaluate'
import type { MaterialStore } from '../../../src/resolver/material/store'
import {
  applyFetch,
  EMPTY_STATE,
  type FetchRecord,
  type ResourceKind,
  type ResourceState,
} from '../../../src/resolver/material/types'

// The material store in memory, the model of the database one
export class MemoryStore implements MaterialStore {
  // by URL and kind
  readonly fetches = new Map<string, FetchRecord[]>()
  readonly evaluations = new Map<string, { height: number; evaluation: DidEvaluation }[]>()
  readonly vtjsc = new Map<string, { height: number; record: VtjscRecord }[]>()
  // by DID and URL: the blocks of the drops
  readonly drops = new Map<string, number[]>()
  // by DID and URL: the blocks where the DID got a DID Document that is not its own
  readonly mismatches = new Map<string, number[]>()

  // the time of a block: one second a block from 2026-01-01T00:00:00Z
  blockTime: (height: number) => bigint | null = (height) => (1_767_225_600n + BigInt(height)) * 1_000_000_000n

  async blockTimeNs(height: number): Promise<bigint | null> {
    return this.blockTime(height)
  }

  async resourceStateAt(url: string, kind: ResourceKind, height: number, from = 0): Promise<ResourceState> {
    let state = EMPTY_STATE
    for (const r of (this.fetches.get(`${url}\0${kind}`) ?? [])
      .filter((x) => x.height >= from && x.height <= height)
      .sort((a, b) => a.height - b.height)) {
      state = applyFetch(state, r)
    }
    return state
  }

  async presentationFloor(did: string, url: string, height: number): Promise<number | null> {
    const at = (this.drops.get(`${did}\0${url}`) ?? []).filter((h) => h <= height)
    return at.length === 0 ? null : Math.max(...at)
  }

  async saveDroppedPresentations(height: number, did: string, urls: readonly string[]): Promise<void> {
    for (const url of urls) {
      const key = `${did}\0${url}`
      this.drops.set(key, [...new Set([...(this.drops.get(key) ?? []), height])])
    }
  }

  async mismatchesOf(did: string, url: string, height: number): Promise<number[]> {
    return (this.mismatches.get(`${did}\0${url}`) ?? []).filter((h) => h <= height).sort((a, b) => a - b)
  }

  async saveMismatches(height: number, rows: readonly { did: string; url: string }[]): Promise<void> {
    for (const r of rows) {
      const key = `${r.did}\0${r.url}`
      this.mismatches.set(key, [...new Set([...(this.mismatches.get(key) ?? []), height])])
    }
  }

  async saveFetches(records: readonly FetchRecord[]): Promise<void> {
    for (const r of records) {
      const key = `${r.url}\0${r.kind}`
      const list = this.fetches.get(key) ?? []
      if (list.some((x) => x.height === r.height)) throw new Error(`two fetches of ${r.url} at ${r.height}`)
      this.fetches.set(key, [...list, r])
    }
  }

  async evaluationAt(did: string, height: number): Promise<DidEvaluation | null> {
    const list = (this.evaluations.get(did) ?? []).filter((x) => x.height <= height)
    return list.length === 0 ? null : list[list.length - 1].evaluation
  }

  async saveEvaluation(height: number, evaluation: DidEvaluation): Promise<void> {
    this.evaluations.set(evaluation.did, [...(this.evaluations.get(evaluation.did) ?? []), { height, evaluation }])
  }

  async vtjscRecordAt(url: string, height: number): Promise<VtjscRecord | null> {
    const list = (this.vtjsc.get(url) ?? []).filter((x) => x.height <= height)
    return list.length === 0 ? null : list[list.length - 1].record
  }

  async saveVtjscRecord(height: number, record: VtjscRecord): Promise<void> {
    this.vtjsc.set(record.url, [...(this.vtjsc.get(record.url) ?? []), { height, record }])
  }
}
