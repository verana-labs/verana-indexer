import type { DidEvaluation, VtjscRecord } from '../../../src/resolver/material/evaluate'
import type { MaterialStore } from '../../../src/resolver/material/store'
import { applyFetch, EMPTY_STATE, type FetchRecord, type ResourceState } from '../../../src/resolver/material/types'

// The material store in memory, the model of the database one
export class MemoryStore implements MaterialStore {
  readonly fetches = new Map<string, FetchRecord[]>()
  readonly evaluations = new Map<string, { height: number; evaluation: DidEvaluation }[]>()
  readonly vtjsc = new Map<string, { height: number; record: VtjscRecord }[]>()

  // the time of a block: one second a block from 2026-01-01T00:00:00Z
  blockTime: (height: number) => bigint | null = (height) => (1_767_225_600n + BigInt(height)) * 1_000_000_000n

  async blockTimeNs(height: number): Promise<bigint | null> {
    return this.blockTime(height)
  }

  async resourceStateAt(url: string, height: number): Promise<ResourceState> {
    let state = EMPTY_STATE
    for (const r of (this.fetches.get(url) ?? [])
      .filter((x) => x.height <= height)
      .sort((a, b) => a.height - b.height)) {
      state = applyFetch(state, r)
    }
    return state
  }

  async saveFetches(records: readonly FetchRecord[]): Promise<void> {
    for (const r of records) {
      const list = this.fetches.get(r.url) ?? []
      if (list.some((x) => x.height === r.height)) throw new Error(`two fetches of ${r.url} at ${r.height}`)
      this.fetches.set(r.url, [...list, r])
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
