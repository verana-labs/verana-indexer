import type { Resolver } from '../eval'
import type { StateReader } from '../eval/types'

export const CHANNELS = [
  'trust',
  'identifiers',
  'credentials',
  'corporation',
  'accreditations',
  'ecosystems',
  'presentations',
  'services',
  'statistics',
  'service',
] as const
export type Channel = (typeof CHANNELS)[number]

// What is stored for a pair: a channel, or the deposit variant of `corporation` and `accreditations`
export type Bit = Channel | 'corporationDeposit' | 'accreditationsDeposit'

export const DEPOSIT_BIT: Partial<Record<Channel, Bit>> = {
  corporation: 'corporationDeposit',
  accreditations: 'accreditationsDeposit',
}

// An event of the block as the recorder reads it; `vsIds` and `corporationIds` are the routing of its items
export interface StreamEvent {
  module: string
  type: string
  txHash: string | null
  attrs: Record<string, string>
  vsIds?: readonly string[]
  corporationIds?: readonly string[]
}

// The items of a genesis at its block of one entity type, as the entities they name: a source of the channels an event of
// that type would be a source of
export interface GenesisSource {
  entityType: string
  vsIds: readonly string[]
  corporationIds: readonly string[]
  ecosystemIds: readonly string[]
  digests: readonly string[]
}

// What happened at the block: the genesis items, events in processing order, DIDs whose material was fetched
export interface BlockSources {
  genesis?: readonly GenesisSource[] | null
  events: readonly StreamEvent[]
  fetches: readonly string[]
}

export interface Trigger {
  kind: 'EVENT' | 'FETCH' | 'GENESIS'
  event: { module: string; type: string } | null
  txHash: string | null
  did: string | null
}

// A trigger as stored: its position in the block and the stored bits it is a source of
export interface StoredTrigger extends Trigger {
  idx: number
  bits: Bit[]
}

export interface PairRef {
  did: string
  vsId: string
}

// One (DID, entry) pair of a block: the stored bits with their inline payload (`true` for a signal)
export interface PairEnvelope extends PairRef {
  bits: Partial<Record<Bit, unknown>>
  triggers: StoredTrigger[]
}

// A bit set for every pair of the entries a corporation owns
export interface CorporationEnvelope {
  corporationId: string
  bit: 'corporation' | 'corporationDeposit'
  triggers: StoredTrigger[]
}

export interface BlockRecord {
  pairs: PairEnvelope[]
  corporations: CorporationEnvelope[]
}

export interface Counters {
  issued: number
  verified: number
}

// The members of the `statistics` object of one entry, at one block
export interface StatMembers {
  service: Counters
  accreditations: Map<string, Counters>
  participations: Map<string, { schemaId: string; role: string; tu: string }>
  ecosystems: Map<string, Counters>
  credentialSchemas: Map<string, Counters>
  corporation: { id: string; tu: string } | null
}

export interface ServiceTerms {
  vsAccount: string
  msgTypes: string[]
  period: number | null
  spendLimit: { denom: string; amount: string }[]
  feeSpendLimit: { denom: string; amount: string }[]
}

// What the recorder reads beyond the evaluator's reader, all at the block of the view
export interface StreamReads {
  // the entries the corporation owns, ascending
  entriesOfCorporation(corporationId: string): Promise<string[]>
  // every identifier string the entry has held up to the block
  vidsOf(vsId: string): Promise<string[]>
  // the entry that is `vs_id` of the corporation
  corporationVsId(corporationId: string): Promise<string | null>
  // the entries of the accreditation entries named, live or deleted
  accreditationVs(id: string): Promise<string | null>
  // content of the owner corporation (null when it does not exist); `deposit`: its `tu` and `fiat_cost` alone
  corporation(corporationId: string, deposit: boolean): Promise<unknown | null>
  // content of the Accreditation entries and participations of the entry; `deposit`: the `tu` and `fiat_cost` of its
  // participations alone
  accreditations(vsId: string, deposit: boolean): Promise<unknown>
  // entries of the accreditation entries below those of the entries and of the corporations
  descendants(vsIds: readonly string[], corporationIds: readonly string[]): Promise<string[]>
  // content of the ecosystems, with their schemas
  ecosystems(ids: readonly string[]): Promise<unknown[]>
  // entries that are `vs_id` of an ecosystem
  ecosystemEntries(): Promise<string[]>
  statistics(vsId: string): Promise<StatMembers | null>
  service(vsId: string): Promise<ServiceTerms | null>
  // every verification method of the DID Document in force, by id
  verificationMethods(did: string): Promise<{ id: string; digestSri: string | null }[]>
  // DIDs whose stored credentials carry the digest
  digestDids(digest: string): Promise<string[]>
  // the VTJSC records whose copy in force started at the block, with the schema its reference named before and after
  vtjscChanges(): Promise<{ url: string; before: string | null; after: string | null }[]>
}

// The state of one block as the recorder reads it
export interface StreamView {
  height: number
  time: bigint
  resolver: Resolver
  reader: StateReader
  reads: StreamReads
}
