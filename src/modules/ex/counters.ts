import type { BlockCtx } from '../../core/types'

export interface ExchangeCount {
  issuance: boolean
  ecosystemId: number
  schemaId: number
  corporationId: number
  // the paying entry: issuer of an issuance, verifier of a presentation
  entryId: number
  // the accreditation the event names for the paying party, as emitted
  accreditationId: number | null
}

// One record counts once per scope: the network, the ecosystem and schema, the paying corporation and entry, and the
// accreditation entry the event names. An issuance adds to `issued`, a presentation to `verified`.
export function writeExchangeCounters(ctx: Pick<BlockCtx, 'metrics'>, c: ExchangeCount): void {
  const metric = c.issuance ? 'issued' : 'verified'
  const scopes: [string, number | null][] = [
    ['GLOBAL', 0],
    ['ECOSYSTEM', c.ecosystemId],
    ['CREDENTIAL_SCHEMA', c.schemaId],
    ['CORPORATION', c.corporationId],
    ['VERIFIABLE_SERVICE', c.entryId],
    ['ACCREDITATION', c.accreditationId],
  ]
  for (const [kind, id] of scopes) if (id !== null) ctx.metrics.add({ kind, id, metric }, 1)
}
