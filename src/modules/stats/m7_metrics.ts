import type { BlockCtx, MetricRef } from '../../core/types'
import { FIAT_FLAG } from './block_end'

type MetricsCtx = Pick<BlockCtx, 'metrics'>

const GLOBAL: Pick<MetricRef, 'kind' | 'id'> = { kind: 'GLOBAL', id: 0 }

// One delta on every key, each entity marked as reached
function addAll(ctx: MetricsCtx, keys: Pick<MetricRef, 'kind' | 'id'>[], metric: string, delta: bigint | number): void {
  for (const key of keys) {
    ctx.metrics.add({ ...key, metric }, delta)
    ctx.metrics.touch(key)
  }
}

// A corporation, counted alone: a genesis lists its service entry among the entries
export function addCorporationCounted(ctx: MetricsCtx): void {
  addAll(ctx, [GLOBAL], 'corporations', 1)
}

// create_corporation: the corporation, and its own service entry when it was created with an identifier
export function addCorporationCreated(ctx: MetricsCtx, hasEntry: boolean): void {
  addCorporationCounted(ctx)
  if (hasEntry) addAll(ctx, [GLOBAL], 'verifiable_services', 1)
}

// register_verifiable_service
export function addVerifiableServiceRegistered(ctx: MetricsCtx): void {
  addAll(ctx, [GLOBAL], 'verifiable_services', 1)
}

const ecosystemKeys = (ecosystemId: number): Pick<MetricRef, 'kind' | 'id'>[] => [
  GLOBAL,
  { kind: 'ECOSYSTEM', id: ecosystemId },
]

// create_ecosystem, or a seeded ecosystem: `archived` is true only for a seeded one
export function addEcosystemCreated(ctx: MetricsCtx, ecosystemId: number, archived = false): void {
  addAll(ctx, ecosystemKeys(ecosystemId), archived ? 'archived_ecosystems' : 'active_ecosystems', 1)
}

// archive_ecosystem: the ecosystem moves to archived, or back
export function moveEcosystem(ctx: MetricsCtx, ecosystemId: number, archived: boolean): void {
  addAll(ctx, ecosystemKeys(ecosystemId), archived ? 'active_ecosystems' : 'archived_ecosystems', -1)
  addAll(ctx, ecosystemKeys(ecosystemId), archived ? 'archived_ecosystems' : 'active_ecosystems', 1)
}

const schemaKeys = (schemaId: number, ecosystemId: number): Pick<MetricRef, 'kind' | 'id'>[] => [
  GLOBAL,
  { kind: 'ECOSYSTEM', id: ecosystemId },
  { kind: 'CREDENTIAL_SCHEMA', id: schemaId },
]

// create_credential_schema, or a seeded schema
export function addSchemaCreated(ctx: MetricsCtx, schemaId: number, ecosystemId: number, archived = false): void {
  addAll(ctx, schemaKeys(schemaId, ecosystemId), archived ? 'archived_schemas' : 'active_schemas', 1)
}

// archive_credential_schema: the schema moves to archived, or back
export function moveSchema(ctx: MetricsCtx, schemaId: number, ecosystemId: number, archived: boolean): void {
  const keys = schemaKeys(schemaId, ecosystemId)
  addAll(ctx, keys, archived ? 'active_schemas' : 'archived_schemas', -1)
  addAll(ctx, keys, archived ? 'archived_schemas' : 'active_schemas', 1)
}

const corporationKeys = (corporationId: number): Pick<MetricRef, 'kind' | 'id'>[] => [
  GLOBAL,
  { kind: 'CORPORATION', id: corporationId },
]

// td slash_trust_deposit: one network slash of `scaled` (an integer of 10^-18 units) on the corporation's deposit
export function addNetworkSlash(ctx: MetricsCtx, corporationId: number, scaled: bigint): void {
  const keys = corporationKeys(corporationId)
  addAll(ctx, keys, 'network_slash_events', 1)
  if (scaled !== BigInt(0)) addAll(ctx, keys, 'network_slashed_tu', scaled)
}

// td repay_slash of the corporation form
export function addNetworkRepay(ctx: MetricsCtx, corporationId: number, scaled: bigint): void {
  if (scaled !== BigInt(0)) addAll(ctx, corporationKeys(corporationId), 'network_repaid_tu', scaled)
}

// The network `fiat_value` follows `tu` by itself; a close of an epoch calls this because the peg may have moved
export function repriceFiat(ctx: MetricsCtx): void {
  ctx.metrics.flag(FIAT_FLAG)
}
