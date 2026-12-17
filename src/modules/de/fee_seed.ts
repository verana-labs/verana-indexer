import { DELETED_MARKER_FIELDS, type Fields, type SeedCtx, type SeedRecord, type Version } from '../../core/types'
import { list, text, timeOf } from '../_values'
import { listIn } from '../co/seed'
import { FEE_GRANT, FEE_GRANT_TYPE } from './entities'
import { termsFields } from './fee_terms'
import { canonicalAccount, coinsOf, compositeOf, periodOf } from './values'

const PAGE = 500
const MARKERS = new Set<string>(DELETED_MARKER_FIELDS)

// A grant the node does not import: no period and an expiration that is not after the genesis time
const droppedAtImport = (period: bigint | null, expiration: bigint | null, genesisTimeNs: bigint): boolean =>
  period === null && expiration !== null && expiration <= genesisTimeNs

// The live rows at the end of the indexed chain
async function liveRows(ctx: SeedCtx): Promise<Version[]> {
  const before = ctx.genesis.initialHeight - 1
  const out: Version[] = []
  let after: number | undefined
  for (;;) {
    const page = await ctx.store.list(ctx.trx, FEE_GRANT, {}, before, { limit: PAGE, after })
    out.push(...page)
    if (page.length < PAGE) return out
    after = page[page.length - 1].entryId
  }
}

const record = (key: string, fields: Fields): SeedRecord => ({ entityType: FEE_GRANT_TYPE, key, fields })

// Genesis `de.fee_grants[]`; a grant the node drops at import keeps the row the indexer holds
export async function seedFeeGrants(appState: unknown, ctx: SeedCtx): Promise<SeedRecord[]> {
  const { genesisTimeNs, initialHeight } = ctx.genesis
  const origin = { granted_at: genesisTimeNs, granted_height: initialHeight }
  const delegates = new Set(
    listIn(appState, 'de', 'delegate_authorizations').map(
      (d) => `${text(d.corporation_id)}/${canonicalAccount(text(d.delegate))}`
    )
  )
  const out = new Map<string, SeedRecord>()
  for (const e of listIn(appState, 'de', 'fee_grants')) {
    const grantor = Number(e.grantor_corporation_id)
    const grantee = canonicalAccount(text(e.grantee))
    const period = periodOf(e.period)
    const expiration = timeOf(e.expiration)
    if (droppedAtImport(period, expiration, genesisTimeNs)) continue
    const key = compositeOf(grantor, grantee)
    const fields = termsFields(grantor, grantee, {
      kind: delegates.has(key) ? 'DELEGATE' : 'VS_ACCOUNT',
      msgTypes: list(e.msg_types).map(String),
      spendLimit: coinsOf(e.spend_limit),
      expiration,
      period,
    })
    out.set(key, record(key, { ...fields, ...origin }))
  }

  // a restart: what the export cannot tell stays as the indexer holds it, so the compare finds no change
  for (const row of await liveRows(ctx)) {
    const f = row.fields
    const next = out.get(row.key)
    if (next || f.kind === 'SPONSORSHIP') continue
    if (!droppedAtImport(f.period as bigint | null, f.expiration as bigint | null, genesisTimeNs)) continue
    const kept: Fields = {}
    for (const [name, value] of Object.entries(f)) if (!MARKERS.has(name)) kept[name] = value
    out.set(row.key, record(row.key, kept))
  }
  return [...out.values()]
}
