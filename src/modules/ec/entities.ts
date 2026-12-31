import { encoders } from '../../core/encode'
import { type BlockCtx, type EntityDef, type RouteHook, type Routing } from '../../core/types'
import { derived, modifiedField, stored } from '../_fields'
import { asNumber, unique } from '../_values'
import { VERIFIABLE_SERVICE } from '../vs/entities'

export const ECOSYSTEM_TYPE = 'ECOSYSTEM'

// Entries and their owners at a height: what an item of an ecosystem, of its schemas, versions and documents links
export async function ecosystemLinks(ctx: BlockCtx, vsIds: (number | null)[], height: number): Promise<Routing> {
  const entries = unique(vsIds)
  const owners: number[] = []
  for (const id of entries) {
    const entry = await ctx.store.get(ctx.trx, VERIFIABLE_SERVICE, id, height)
    const owner = asNumber(entry?.fields.corporation_id)
    if (owner !== null && !owners.includes(owner)) owners.push(owner)
  }
  return {
    vsIds: entries,
    corporationIds: owners.sort((a, b) => a - b),
    corpAll: false,
    vidRefs: [],
    accounts: [],
    exchangeId: null,
    network: false,
  }
}

// `vs_id`, and for an update the former entry the event names; the signer is added by the item writer
export const ecosystemRoute: RouteHook = (ctx, entry, source) =>
  ecosystemLinks(
    ctx,
    [asNumber(entry.fields.vs_id), source.event ? asNumber(source.event.attrs.former_vs_id) : null],
    entry.validFrom
  )

// The ecosystem entry of an id at a height, and what its objects link: the ecosystem's entry and its owner
export async function ecosystemOfId(ctx: BlockCtx, ecosystemId: number, height: number): Promise<Routing> {
  const row = await ctx.store.get(ctx.trx, ECOSYSTEM, ecosystemId, height)
  return ecosystemLinks(ctx, [asNumber(row?.fields.vs_id)], height)
}

// ES-QRY-1/-2 object. `creation_fee` and `archived_at` are derived by the spec and kept as columns: a list page needs no
// item scan, and the create and archive items carry them. `active_version` and `acceptance_deadline` are set by gf.
export const ECOSYSTEM: EntityDef = {
  type: ECOSYSTEM_TYPE,
  table: 'ecosystem',
  key: { kind: 'chain_id', parts: ['id'], reusable: false },
  deletable: false,
  fields: [
    stored('id', 'int8', encoders.int64, { source: 'event ecosystem_id' }),
    stored('vs_id', 'int8', encoders.int64, { source: 'decoded vs_id; event vs_id on update' }),
    stored('created', 'time', encoders.time('seconds'), { source: 'event now' }),
    stored('archived', 'bool', encoders.bool, { source: 'false; decoded archive on archive_ecosystem' }),
    stored('language', 'text', encoders.text, { source: 'decoded language' }),
    stored('active_version', 'int4', encoders.int32, { source: '1 at creation; gf increase event' }),
    stored('acceptance_deadline', 'time', encoders.time('seconds'), {
      nullable: true,
      source: 'null at creation; gf increase event',
    }),
    stored('archived_at', 'time', encoders.time('sub'), {
      nullable: true,
      source: 'block time of the archive that set archived; null otherwise and for a genesis ecosystem',
    }),
    stored('creation_fee', 'jsonb', encoders.json, {
      nullable: true,
      source: 'event creation_fee as a Coin; null from genesis',
    }),
    modifiedField(),
    derived('vid', 'vid of vs_id at the response block'),
    derived('corporation_id', 'owner of vs_id at the response block'),
    derived('ecosystem_vs_history', 'ecosystem_vs_history rows, oldest first'),
    derived('active_schemas', 'schemas of the ecosystem not archived at the response block'),
    derived('archived_schemas', 'schemas of the ecosystem archived at the response block'),
  ],
  route: ecosystemRoute,
}
