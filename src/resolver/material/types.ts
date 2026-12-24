import type { Buffer } from 'node:buffer'
import type { FetchErrorCode } from '../fetch/transport'

export type ResourceKind = 'DID_DOCUMENT' | 'LINKED_VP' | 'VTJSC'

// One fetch of a URL at a block, as it is stored: the bytes as received, or the failure
export type FetchRecord =
  | {
      ok: true
      url: string
      kind: ResourceKind
      height: number
      finalUrl: string
      contentType: string | null
      bytes: Buffer
      sha256: string
    }
  | { ok: false; url: string; kind: ResourceKind; height: number; error: FetchErrorCode }

export type FetchedCopy = Extract<FetchRecord, { ok: true }>

// What the fetches of a URL at or before a block add up to
export interface ResourceState {
  // the latest successful fetch
  copy: FetchedCopy | null
  // failed fetches since it
  failuresSince: number
  // the failure of the latest fetch, when it failed
  lastError: FetchErrorCode | null
}

export const EMPTY_STATE: ResourceState = { copy: null, failuresSince: 0, lastError: null }

// What is in force for a URL (FETCH-8): the latest copy stays through one failed fetch and is dropped by a second
export interface InForce {
  copy: FetchedCopy | null
  error: FetchErrorCode | null
}

export function inForce(state: ResourceState): InForce {
  return {
    copy: state.failuresSince <= 1 ? state.copy : null,
    error: state.failuresSince > 0 ? state.lastError : null,
  }
}

export function applyFetch(state: ResourceState, record: FetchRecord): ResourceState {
  if (record.ok) return { copy: record, failuresSince: 0, lastError: null }
  return { copy: state.copy, failuresSince: state.failuresSince + 1, lastError: record.error }
}

// Reads the material in force at a block
export interface ResourceReader {
  inForce(url: string, kind: ResourceKind): Promise<InForce>
  // the block time of a fetch, in nanoseconds; null for a height with no block
  timeOfHeight(height: number): Promise<bigint | null>
}
