import type { PairEnvelope, PairRef, StreamView } from '../../resolver/stream'

// Reads the selection and the lists need besides the recorder's, all at the block of the view
export interface SelectionReads {
  // the entries whose vs_account is one of the accounts (normalised) at the end of the block
  entriesOfAccounts(accounts: string[]): Promise<string[]>
  // the entries holding a live Accreditation entry whose validator is a live entry of one of the entries
  childEntries(vsIds: string[]): Promise<string[]>
  // every credential schema whose json_schema_digest_sri is the text, archived or not
  schemasByDigest(sri: string): Promise<string[]>
  // the entries whose current identifier presents a credential of one of the schemas itself, ascending, after an entry
  presentingEntries(schemaIds: readonly string[], after?: string | null, limit?: number): Promise<PairRef[]>
}

export interface VtView extends StreamView {
  sel: SelectionReads
}

// What the stream, List Changes, List Indexed DIDs and List Presented Credentials read
export interface VtPorts {
  // the last processed block and its time
  head(): Promise<{ height: number; timeNs: bigint }>
  // the state at a block (processed, or being applied)
  viewAt(height: number): Promise<VtView>
  // the stored envelopes of a block, corporation bits expanded, in stream order
  envelopesAt(height: number): Promise<PairEnvelope[]>
  // the blocks in [from, to] that hold stored envelopes, ascending, at most `limit`; with `bits`, only those that set one;
  // with `within`, only blocks that hold an envelope of an entry the selector selects there or of its issuers (a superset)
  heightsWithEnvelopes(
    from: number,
    to: number,
    limit: number,
    bits?: readonly string[],
    within?: Selector
  ): Promise<number[]>
  // the entries among `vsIds` that the selector selects at the block or whose credentials one it selects relies on
  issuerReach(selector: Selector, height: number, vsIds: readonly string[]): Promise<string[]>
  // the pairs List Indexed DIDs lists at a block, after a cursor, at most `limit`
  indexedDids(
    height: number,
    selector: Selector,
    match: 'CURRENT' | 'FORMER' | undefined,
    after: DidsAfter | null,
    limit: number
  ): Promise<DidRow[]>
  // the first `limit` blocks of [from, to] with an envelope the selector selects, each with the selected envelopes,
  // and the block after them that has one
  changedBlocks(
    selector: Selector,
    bits: readonly string[],
    from: number,
    to: number,
    limit: number
  ): Promise<ChangedPage>
  // the time of a block; a RangeError for a block that is not indexed
  timeOf(height: number): Promise<bigint>
  // the first indexed block after `height`, null when there is none
  nextHeight(height: number): Promise<number | null>
  // the first block of the WL-ECS version in force at each of the blocks
  ecsFromHeights(heights: readonly number[]): Promise<number[]>
}

export interface Selector {
  dids?: string[]
  corporationId?: string
  vsAccounts?: string[]
  schemaIds?: string[]
  includeIssuers?: boolean
}

export interface ChangedBlock {
  height: number
  timeNs: bigint
  envelopes: PairEnvelope[]
}

export interface ChangedPage {
  blocks: ChangedBlock[]
  next: number | null
}

export interface DidRow {
  did: string
  vsId: string
  corporationId: string
  match: 'CURRENT' | 'FORMER'
  transitionUntil: bigint | null
  // the acquired height of the row that makes it CURRENT or FORMER
  acquired: number
}

export interface DidsAfter {
  vsId: string
  match: 'CURRENT' | 'FORMER'
  acquired: number
  did: string
}
