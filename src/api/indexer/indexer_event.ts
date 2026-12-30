import { type ActivityItem, type Db, type Fields, type Origin, toNs, toRowNumber } from '../../core/types'
import { type ActivityItemJson, type ActivityRow, renderActivityItem } from './activity'
import { inWindow, listRoutingResolvers, ownersOf, type RoutingResolver, vidRowsOf } from './routing'

export interface IndexerEvent extends ActivityItemJson {
  type: 'indexer-event'
  vs_ids: string[]
  vids: string[]
  corporation_ids: string[]
  accounts: string[]
  exchange_id: string | null
  network: boolean
}

// Routing fields expanded at the event's block
export interface Expansion {
  vsIds: string[]
  vids: string[]
  corporationIds: string[]
}

const asArray = (value: unknown): unknown[] => (Array.isArray(value) ? value : [])

// A row of `activity_items` as the item writer built it
export function itemOfRow(row: Record<string, unknown>): ActivityItem {
  return {
    id: toRowNumber(row.id as string | number),
    height: toRowNumber(row.height as string | number),
    timeNs: toNs(row.time_ns as string | number),
    origin: row.origin as Origin,
    txHash: (row.tx_hash as string | null) ?? null,
    msgIndex: (row.msg_index as number | null) ?? null,
    proposalId: (row.proposal_id as string | null) ?? null,
    msg: (row.msg as string | null) ?? null,
    msgTypeUrl: (row.msg_type_url as string | null) ?? null,
    msgType: (row.msg_type as string | null) ?? null,
    message: row.message ?? null,
    signer: (row.signer as string | null) ?? null,
    corporationId: (row.corporation_id as string | null) ?? null,
    eventModule: (row.event_module as string | null) ?? null,
    eventType: (row.event_type as string | null) ?? null,
    attributes: (row.attributes ?? {}) as Record<string, string>,
    entityType: row.entity_type as string,
    entityKey: row.entity_key as string,
    changes: (row.changes ?? {}) as Fields,
    previous: (row.previous ?? {}) as Fields,
    routing: {
      vsIds: asArray(row.vs_ids).map((v) => toRowNumber(v as string)),
      corporationIds: asArray(row.corporation_ids).map((v) => toRowNumber(v as string)),
      corpAll: row.corp_all === true,
      vidRefs: asArray(row.vid_refs).map((v) => toRowNumber(v as string)),
      accounts: asArray(row.accounts) as string[],
      exchangeId: (row.exchange_id as string | null) ?? null,
      network: row.network === true,
    },
  }
}

const byNumber = (a: string, b: string): number => (BigInt(a) < BigInt(b) ? -1 : BigInt(a) > BigInt(b) ? 1 : 0)
const sortedIds = (values: Iterable<string>): string[] => [...new Set(values)].sort(byNumber)

// Entries an item is linked to, owners, and identifiers, from the registered resolvers; direct columns only when none is
export async function expandItems(
  db: Db,
  items: ActivityItem[],
  resolvers: RoutingResolver[] = listRoutingResolvers()
): Promise<Map<number, Expansion>> {
  const out = new Map<number, Expansion>()
  const direct = (item: ActivityItem): string[] => item.routing.vsIds.map(String)
  const all = items.filter((i) => i.routing.corpAll)
  const ownedBy = await ownersOf(
    db,
    { corporations: [...new Set(all.flatMap((i) => i.routing.corporationIds.map(String)))] },
    resolvers
  )
  const vsOf = new Map<number, string[]>()
  for (const item of items) {
    const entries = new Set(direct(item))
    if (item.routing.corpAll) {
      const corporations = new Set(item.routing.corporationIds.map(String))
      for (const o of ownedBy) if (corporations.has(o.corporation) && o.from <= item.height) entries.add(o.entry)
    }
    vsOf.set(item.id, sortedIds(entries))
  }
  const entryIds = [...new Set([...vsOf.values()].flat())]
  const owners = new Map((await ownersOf(db, { entries: entryIds }, resolvers)).map((o) => [o.entry, o.corporation]))
  const refs = [...new Set(items.flatMap((i) => i.routing.vidRefs.map(String)))]
  const rows = await vidRowsOf(db, { entries: entryIds, refs }, resolvers)
  const byEntry = new Map<string, typeof rows>()
  const byRef = new Map(rows.map((r) => [r.ref, r]))
  for (const row of rows) byEntry.set(row.entry, [...(byEntry.get(row.entry) ?? []), row])
  for (const item of items) {
    const vsIds = vsOf.get(item.id) ?? []
    const corporations = new Set(item.routing.corporationIds.map(String))
    for (const entry of vsIds) {
      const owner = owners.get(entry)
      if (owner !== undefined) corporations.add(owner)
    }
    if (item.corporationId !== null) corporations.add(item.corporationId)
    const held = [
      ...vsIds.flatMap((e) => (byEntry.get(e) ?? []).filter((r) => inWindow(r, item.height))),
      ...item.routing.vidRefs.flatMap((ref) => byRef.get(String(ref)) ?? []),
    ].sort((a, b) => b.from - a.from || byNumber(b.ref, a.ref))
    out.set(item.id, {
      vsIds,
      vids: [...new Set(held.map((r) => r.vid))],
      corporationIds: sortedIds(corporations),
    })
  }
  return out
}

const rowOfItem = (item: ActivityItem): ActivityRow => ({
  id: item.id,
  origin: item.origin,
  height: item.height,
  time_ns: item.timeNs,
  tx_hash: item.txHash,
  msg_index: item.msgIndex,
  proposal_id: item.proposalId,
  msg: item.msg,
  msg_type_url: item.msgTypeUrl,
  msg_type: item.msgType,
  message: item.message,
  signer: item.signer,
  corporation_id: item.corporationId,
  event_module: item.eventModule,
  event_type: item.eventType,
  attributes: item.attributes,
  entity_type: item.entityType,
  entity_key: item.entityKey,
  changes: item.changes,
  previous: item.previous,
})

// The ActivityItem part is rendered by `renderActivityItem`; this adds the routing fields
export function renderIndexerEvent(item: ActivityItem, expansion: Expansion): IndexerEvent {
  return {
    type: 'indexer-event',
    ...renderActivityItem(rowOfItem(item)),
    vs_ids: expansion.vsIds,
    vids: expansion.vids,
    corporation_ids: expansion.corporationIds,
    accounts: item.routing.accounts,
    exchange_id: item.routing.exchangeId,
    // a corporation that owns no entry is still linked to the event
    network: expansion.vsIds.length === 0 && !item.routing.corpAll,
  }
}

export async function renderIndexerEvents(
  db: Db,
  items: ActivityItem[],
  resolvers: RoutingResolver[] = listRoutingResolvers()
): Promise<IndexerEvent[]> {
  const expansions = await expandItems(db, items, resolvers)
  return items.map((item) => renderIndexerEvent(item, expansions.get(item.id) as Expansion))
}
