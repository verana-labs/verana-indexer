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
  // the block of that failure
  lastFailureHeight: number | null
}

export const EMPTY_STATE: ResourceState = { copy: null, failuresSince: 0, lastError: null, lastFailureHeight: null }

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
  if (record.ok) return { copy: record, failuresSince: 0, lastError: null, lastFailureHeight: null }
  return {
    copy: state.copy,
    failuresSince: state.failuresSince + 1,
    lastError: record.error,
    lastFailureHeight: record.height,
  }
}

// The state of a DID Document for a DID that fetched, at the blocks given, a document that is not its own: each is a
// failed fetch of the DID, counted after the copy
export function withMismatches(state: ResourceState, heights: readonly number[]): ResourceState {
  const later = heights.filter((h) => h > (state.copy?.height ?? -1))
  if (later.length === 0) return state
  const last = Math.max(...later)
  const latest = state.lastFailureHeight === null || last > state.lastFailureHeight
  return {
    copy: state.copy,
    failuresSince: state.failuresSince + later.length,
    lastError: latest ? 'UNREACHABLE' : state.lastError,
    lastFailureHeight: latest ? last : state.lastFailureHeight,
  }
}

// Reads the material in force at a block
export interface ResourceReader {
  // `did` is the DID the material is read for: a presentation it dropped is not in force for it
  inForce(url: string, kind: ResourceKind, did?: string): Promise<InForce>
  // the block time of a fetch, in nanoseconds; null for a height with no block
  timeOfHeight(height: number): Promise<bigint | null>
}
