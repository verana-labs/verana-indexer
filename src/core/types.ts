import type { Knex } from 'knex'

export type Db = Knex | Knex.Transaction
export type Trx = Knex.Transaction

export type Json = null | boolean | number | string | Json[] | { [key: string]: Json }
export type Fields = Record<string, unknown>

export interface Coin {
  denom: string
  amount: string
}

export interface Logger {
  debug(message: string, data?: Record<string, unknown>): void
  info(message: string, data?: Record<string, unknown>): void
  warn(message: string, data?: Record<string, unknown>): void
  error(message: string, data?: Record<string, unknown>): void
}

// Decoded chain data

export type Mode = 'PreBlock' | 'BeginBlock' | 'EndBlock'

export interface ChainEvent {
  type: string
  attrs: Record<string, string>
  msgIndex: number | null
  mode: Mode | null
  module: string | null
  seq: number
}

export interface DecodedMsg {
  typeUrl: string
  value: unknown
  inner: DecodedMsg[] | null
}

export interface DecodedTx {
  index: number
  hash: string
  code: number
  codespace: string
  log: string
  gasWanted: string
  gasUsed: string
  // from the `tx` event that carries `fee`: [] and null without one
  fee: Coin[]
  feePayer: string | null
  // the payer the transaction declares, its fee `granter`
  declaredFeePayer: string
  feeGranter: string
  messages: DecodedMsg[]
  events: ChainEvent[]
}

export interface DecodedBlock {
  chainId: string
  height: number
  timeNs: bigint
  hash: string
  txs: DecodedTx[]
  preBlock: ChainEvent[]
  beginBlock: ChainEvent[]
  endBlock: ChainEvent[]
}

export type Origin = 'GENESIS' | 'TX' | 'PROPOSAL' | 'END_BLOCK'

export interface Batch {
  origin: Origin
  txIndex: number | null
  txHash: string | null
  msgIndex: number | null
  msg: DecodedMsg | null
  proposalId: string | null
  signer: string | null
  failed: boolean
  ante: boolean
  events: ChainEvent[]
}

// A group proposal: its messages and the group policy that executes it (null when unknown)
export interface ProposalRecord {
  messages: DecodedMsg[]
  policy: string | null
}

export interface ProposalLookup {
  proposal(proposalId: string): ProposalRecord | null
}

// Entity definitions

export type FieldKind = 'stored' | 'derived' | 'item' | 'proxied'

export type SqlType = 'text' | 'int4' | 'int8' | 'time' | 'numeric' | 'bool' | 'jsonb' | 'text[]' | 'int8[]'

// Storage value (bigint times, string amounts) to response JSON
export type FieldEncoder = (value: unknown) => Json

export interface FieldDef {
  name: string
  // column name when the field name is longer than a Postgres identifier (63 bytes)
  column?: string
  kind: FieldKind
  sql: SqlType
  nullable: boolean
  encode: FieldEncoder
  // where the value comes from: event attribute, decoded message, genesis, or a note for derived and proxied fields
  source?: string
}

// chain_id: the key is the on-chain numeric id and is the entry id
// composite, bytes, singleton: the store maps the key to an indexer entry id
export type KeyKind = 'chain_id' | 'composite' | 'bytes' | 'singleton'

export interface KeyDef {
  kind: KeyKind
  // names of the key parts, in order
  parts: string[]
  // a live key whose entry ended may be reused; a reuse opens a new entry
  reusable: boolean
  // key value of a def that shares its entity type with others (MODULE_PARAMS: the module name)
  singleton?: string
}

export interface Routing {
  vsIds: number[]
  corporationIds: number[]
  // all entries of corporationIds
  corpAll: boolean
  vidRefs: number[]
  accounts: string[]
  exchangeId: string | null
  network: boolean
}

export interface Version {
  entryId: number
  key: string
  validFrom: number
  // null = current
  validTo: number | null
  fields: Fields
}

// `source` tells where the item comes from: its batch, message and event
export type RouteHook = (ctx: BlockCtx, entry: Version, source: ItemSource) => Routing | Promise<Routing>

export interface EntityDef {
  // ActivityItem entity_type
  type: string
  // table prefix: <table>_v holds versions, <table>_keys the key map
  table: string
  key: KeyDef
  fields: FieldDef[]
  // carries the DeletedMarker fields
  deletable: boolean
  route: RouteHook
  // entries come from genesis: a restart ends the live ones the export no longer carries
  seeded?: boolean
  // stored fields no item carries and the restart compare ignores
  hidden?: readonly string[]
}

// Store, items, metrics

export interface ListWhere {
  equals?: Fields
  includeDeleted?: boolean
}

export interface Page {
  limit: number
  // entry id the page starts after (before, when descending)
  after?: number
  // entry ids descending, default ascending
  descending?: boolean
}

export interface WriteResult {
  created: boolean
  version: Version
}

export interface Store {
  // rewrites the version of block `height` when one exists, else closes the current one and inserts
  write(trx: Trx, def: EntityDef, entryId: number, height: number, fields: Fields): Promise<WriteResult>
  get(db: Db, def: EntityDef, entryId: number, height: number): Promise<Version | null>
  // the versions of the entries that exist at `height`, one read; absent entries are not in the map
  getMany(db: Db, def: EntityDef, entryIds: number[], height: number): Promise<Map<number, Version>>
  list(db: Db, def: EntityDef, where: ListWhere, height: number, page: Page): Promise<Version[]>
  // live entry of a key, null when none
  liveKey(db: Db, def: EntityDef, key: string): Promise<number | null>
  // opens a new entry for the key, ids from per-type deterministic counters
  newEntry(trx: Trx, def: EntityDef, key: string): Promise<number>
  // drops the loaded counters; call after a rollback
  reset(): void
}

export interface ActivityItem {
  id: number
  height: number
  timeNs: bigint
  origin: Origin
  txHash: string | null
  msgIndex: number | null
  proposalId: string | null
  msg: string | null
  msgTypeUrl: string | null
  // MSG_TYPE_ name, null when the message has no MsgType value
  msgType: string | null
  message: unknown
  signer: string | null
  corporationId: string | null
  eventModule: string | null
  eventType: string | null
  attributes: Record<string, string>
  entityType: string
  entityKey: string
  changes: Fields
  previous: Fields
  routing: Routing
}

// Where an item comes from when no handler is running: genesis seeding, a tick, an xr expiry
export interface ItemSource {
  ctx: BlockCtx
  origin: Origin
  height: number
  timeNs: bigint
  batch: Batch | null
  event: ChainEvent | null
}

export type ItemContext = HandlerCtx | MsgHookCtx | ItemSource

export interface ItemWriter {
  // call before the store write of the same change: `previous` is read from the current version
  // `changes` hold storage values; the item carries them encoded
  emit(source: ItemContext, def: EntityDef, entryId: number, key: string, changes: Fields): Promise<ActivityItem>
  // inserts the buffered items, in id order
  flush(trx: Trx): Promise<ActivityItem[]>
  // drops the buffer and the id counter; call after a rollback
  reset(): void
}

export interface MetricRef {
  kind: string
  id: number
  metric: string
}

export interface MetricWriter {
  add(ref: MetricRef, delta: bigint | number): void
  // the event reached the entity even if its deltas cancel: the block still counts as a change in its scope
  touch(ref: Pick<MetricRef, 'kind' | 'id'>): void
  // a named request for the block-end steps of this block
  flag(name: string): void
  // writes one row per touched key: previous value + accumulated delta
  flush(trx: Trx, height: number): Promise<void>
  // latest value at or below `height`, 0n when none
  read(db: Db, ref: MetricRef, height: number): Promise<bigint>
  // drops pending deltas; call after a rollback
  reset(): void
}

// Handler contexts

export interface BlockCtx {
  trx: Trx
  block: DecodedBlock
  proposals: ProposalLookup
  store: Store
  items: ItemWriter
  metrics: MetricWriter
  log: Logger
  // the next due time of the tick sources must be recomputed after this block
  scheduleAt(timeNs: bigint): void
}

export interface HandlerCtx extends BlockCtx {
  batch: Batch
  event: ChainEvent
}

export type Handler = (ctx: HandlerCtx) => void | Promise<void>

// A message that emits no event of its own: the hook runs once per executed message batch, after the batch's events
export interface MsgHookCtx extends BlockCtx {
  batch: Batch
  msg: DecodedMsg
  event: null
}

export type MsgHook = (ctx: MsgHookCtx) => void | Promise<void>

export type GenesisKind = 'FIRST' | 'EXPORTED'

export interface GenesisInfo {
  chainId: string
  initialHeight: number
  genesisTimeNs: bigint
  kind: GenesisKind
  vprId: string
}

export interface SeedRecord {
  entityType: string
  key: string
  fields: Fields
}

export interface SeedCtx {
  trx: Trx
  genesis: GenesisInfo
  store: Store
  items: ItemWriter
  metrics: MetricWriter
  log: Logger
  // records of the modules that ran before this one
  seeded(entityType: string): SeedRecord[]
}

export interface TickSource {
  name: string
  // runs before the other sources of the block (expiry items)
  expiry?: boolean
  // earliest time (ns) at which the source has work, null when none
  nextDue(trx: Trx): Promise<bigint | null>
  // trigger window (afterNs, timeNs]: afterNs is the time of the previous block
  run(ctx: BlockCtx, height: number, timeNs: bigint, afterNs: bigint): Promise<void>
}

export interface Segment {
  seq: number
  chainId: string
  kind: GenesisKind
  initialHeight: number
  genesisTimeNs: bigint
  genesisHash: string | null
  // null for the current segment
  lastHeight: number | null
  vprId: string | null
}

// handlers and skips are event keys: `<module>/<type>`
export interface ModuleDef {
  name: string
  entities: EntityDef[]
  handlers: Record<string, Handler>
  // message type URL to a hook for a message that emits no event; run in batch order, never for an ante or failed batch
  msgHooks?: Record<string, MsgHook>
  skips: string[]
  seed?: (appState: unknown, ctx: SeedCtx) => SeedRecord[] | Promise<SeedRecord[]>
  // writes the side tables the seeded items link (identifier rows), after the seeders ran and before any item is written;
  // it must leave an unchanged entry alone, since a restart runs it too
  seedEffects?: (appState: unknown, ctx: SeedCtx) => void | Promise<void>
  seedAfter: string[]
  ticks: TickSource[]
  // restart step 4, after the compare of the new segment's genesis
  onRestart?: (ctx: BlockCtx, segment: Segment) => void | Promise<void>
}

// Pure helpers

export const DELETED_MARKER_FIELDS = [
  'deleted',
  'deleted_at',
  'deleted_height',
  'swept_height',
  'end_reason',
  'deleted_tx_hash',
] as const

export const defineModule = (def: ModuleDef): ModuleDef => def

export const eventKey = (module: string, type: string): string => `${module}/${type}`

export function splitEventKey(key: string): { module: string; type: string } | null {
  const at = key.indexOf('/')
  if (at <= 0 || at === key.length - 1) return null
  return { module: key.slice(0, at), type: key.slice(at + 1) }
}

export const compositeKey = (...parts: (string | number | bigint)[]): string => parts.join('/')

export const splitKey = (key: string): string[] => key.split('/')

export const emptyRouting = (): Routing => ({
  vsIds: [],
  corporationIds: [],
  corpAll: false,
  vidRefs: [],
  accounts: [],
  exchangeId: null,
  network: false,
})

export const networkRouting = (): Routing => ({ ...emptyRouting(), network: true })

export const fieldsOfKind = (def: EntityDef, kind: FieldKind): FieldDef[] => def.fields.filter((f) => f.kind === kind)

// Heights and row ids come back from pg as int8 strings
export function toRowNumber(value: string | number | bigint): number {
  const n = typeof value === 'number' ? value : Number(value)
  if (!Number.isSafeInteger(n)) throw new Error(`integer out of the safe range: ${String(value)}`)
  return n
}

// Nanosecond times come back from pg as decimal strings and are bigint in code
export const toNs = (value: string | number | bigint): bigint => BigInt(value)
