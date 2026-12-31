// The reads of TRQP at one block and the block list they depend on. Ids are decimal strings, times are ns.

export interface TrqpPoint {
  height: number
  timeNs: bigint
}

export interface TrqpBlocks {
  vprId: string
  // time of the earliest segment's genesis
  genesisTimeNs: bigint
  firstHeight: number
  processedHeight: number
  timeOf(height: number): Promise<bigint>
  // the last processed block whose time is at or before tNs, null before the first indexed block
  atOrBefore(tNs: bigint): Promise<number | null>
}

export interface TrqpEntry {
  id: string
  corporationId: string
}

export interface TrqpSchema {
  id: string
  ecosystemId: string
  archived: boolean
  issuerMode: string
  verifierMode: string
  verifierCredentialSchemaIds: string[]
}

export interface TrqpEcosystem {
  id: string
  vsId: string
  created: bigint
  archived: boolean
  activeVersion: number
  // start of the current vs_id period
  identifierSince: bigint | null
}

export interface TrqpAccreditation {
  id: string
  state: string
  effectiveFrom: bigint | null
  effectiveUntil: bigint | null
  excludedAbove: boolean
  deleted: boolean
}

export interface TrqpDeposit {
  // 18-digit decimal
  tu: string
  barred: boolean
}

// What the evaluation reads at one block, judged at its time
export interface TrqpReads {
  // the entry whose current identifier is did
  entryOfDid(did: string): Promise<TrqpEntry | null>
  entry(vsId: string): Promise<TrqpEntry | null>
  schema(id: string): Promise<TrqpSchema | null>
  ecosystem(id: string): Promise<TrqpEcosystem | null>
  // entries of a participation, live or deleted, by id
  accreditations(vsId: string, schemaId: string, role: string): Promise<TrqpAccreditation[]>
  deposit(vsId: string, schemaId: string, role: string): Promise<TrqpDeposit | null>
  corporationBarred(corporationId: string): Promise<boolean>
  ecosystemBarred(ecosystemId: string, corporationId: string): Promise<boolean>
  // Check Acceptance passes (accepted or in grace); asked for a corporation that does not control the ecosystem
  gfAccepted(ecosystemId: string, corporationId: string): Promise<boolean>
  // tu_peg_value in force, 18-digit decimal
  peg(): Promise<string>
}

// Credentials D presents itself that resolve as trusted at the point, with the schema they name
export interface CredentialTrust {
  passing(point: TrqpPoint, did: string, vsId: string, allowedSchemaIds: string[]): Promise<{ schemaId: string }[]>
}

export interface TrqpReader {
  blocks: TrqpBlocks
  at(point: TrqpPoint): TrqpReads
  credentials: CredentialTrust
}
