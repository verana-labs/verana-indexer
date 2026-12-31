import { fromBech32 } from '@cosmjs/encoding'
import { msgField, signerOf, signersOf } from '../batch/msg_fields'
import { emptyToNull } from '../encode/event_values'
import { renderNodeJson } from '../encode/node_json'
import { cleanRow, jsonText } from '../encode/sanitize'
import { itemFields } from '../store/entity_table'
import {
  type ActivityItem,
  type Batch,
  type BlockCtx,
  type ChainEvent,
  type Db,
  type DecodedMsg,
  type EntityDef,
  type Fields,
  type HandlerCtx,
  type ItemContext,
  type ItemSource,
  type ItemWriter,
  type Json,
  type MsgHookCtx,
  type Origin,
  type Trx,
  toRowNumber,
  type Version,
} from '../types'
import { msgTypeOf, shortMsgName } from './msg_type'

const EXCLUDED_ATTRIBUTES = new Set(['module', 'msg', 'msg_index', 'mode'])
const INSERT_CHUNK = 500

export interface ItemWriterOptions {
  // proto JSON of a decoded message; default converts the decoded value
  messageJson?: (msg: DecodedMsg) => unknown
  // corporation whose policy address is `address` at `height`: the signer, or the `corporation` a message names
  corporationOf?: (db: Db, address: string, height: number) => Promise<string | null>
}

export const handlerSource = (ctx: HandlerCtx | MsgHookCtx): ItemSource => ({
  ctx,
  origin: ctx.batch.origin,
  height: ctx.block.height,
  timeNs: ctx.block.timeNs,
  batch: ctx.batch,
  event: ctx.event,
})

export const genesisSource = (ctx: BlockCtx, height: number, timeNs: bigint): ItemSource => ({
  ctx,
  origin: 'GENESIS',
  height,
  timeNs,
  batch: null,
  event: null,
})

// Time triggers and xr expiry: no event, no message
export const tickSource = (ctx: BlockCtx, height: number, timeNs: bigint): ItemSource => ({
  ctx,
  origin: 'END_BLOCK',
  height,
  timeNs,
  batch: null,
  event: null,
})

export const toSource = (source: ItemContext): ItemSource =>
  'batch' in source && 'event' in source && 'block' in source
    ? handlerSource(source as HandlerCtx | MsgHookCtx)
    : (source as ItemSource)

function idString(value: unknown): string | null {
  if (value === null || value === undefined) return null
  let text: string
  if (typeof value === 'object') {
    const long = value as { low?: number; high?: number; unsigned?: boolean }
    if (typeof long.low !== 'number' || typeof long.high !== 'number') return null
    text = String((BigInt(long.unsigned ? long.high >>> 0 : long.high) << BigInt(32)) + BigInt(long.low >>> 0))
  } else {
    text = String(value)
  }
  return /^\d+$/.test(text) && BigInt(text) !== BigInt(0) ? BigInt(text).toString() : null
}

function isAccount(text: string): boolean {
  try {
    fromBech32(text)
    return true
  } catch {
    return false
  }
}

// Accounts the event concerns by its message: the signer and the signers of the message
function messageAccounts(signer: string | null, msg: DecodedMsg | null): string[] {
  return [...new Set([...(signer === null ? [] : [signer]), ...signersOf(msg)])].filter(isAccount)
}

// The `corporation` of a message is a policy address (resolved through the lookup) or an id
async function namedCorporation(
  msg: DecodedMsg | null,
  lookup: (address: string) => Promise<string | null>
): Promise<{ named: boolean; id: string | null }> {
  if (!msg) return { named: false, id: null }
  const raw = (msg.value as Record<string, unknown> | null | undefined)?.corporation
  const id = idString(raw)
  if (id !== null) return { named: true, id }
  const text = msgField(msg, 'corporation')
  if (text === null || text === '') return { named: false, id: null }
  return { named: true, id: await lookup(text) }
}

// A proposal item carries the msg attribute of the node: it is the only record of the message once the proposal is pruned
function proposalMessage(
  origin: string,
  batch: Batch | null | undefined,
  event: ChainEvent | null | undefined
): unknown {
  if (origin !== 'PROPOSAL') return null
  const text = event?.attrs.msg ?? batch?.events.find((e) => e.attrs.msg !== undefined)?.attrs.msg
  if (text === undefined) return null
  try {
    return JSON.parse(text)
  } catch {
    return null
  }
}

const EXCHANGE_EVENTS = new Set(['credential_issuance', 'credential_presentation'])

// The `exchange_id` of the closing event of an exchange batch; every item of the batch routes by it
function exchangeIdOf(batch: Batch | null | undefined): string | null {
  const closing = batch?.events.find((e) => e.module === 'ac' && EXCHANGE_EVENTS.has(e.type))
  return emptyToNull(closing?.attrs.exchange_id)
}

export class ActivityItemWriter implements ItemWriter {
  private nextId: number | null = null
  private buffer: ActivityItem[] = []

  constructor(private readonly options: ItemWriterOptions = {}) {}

  private messageJson(msg: DecodedMsg): unknown {
    return (this.options.messageJson ?? ((m) => renderNodeJson(m.typeUrl, m.value)))(msg)
  }

  reset(): void {
    this.nextId = null
    this.buffer = []
  }

  // the items not yet flushed, in id order
  pending(): readonly ActivityItem[] {
    return this.buffer
  }

  async emit(
    context: ItemContext,
    def: EntityDef,
    entryId: number,
    key: string,
    changes: Fields
  ): Promise<ActivityItem> {
    const src = toSource(context)
    const { ctx, batch, event } = src
    const known = itemFields(def)
    // the item-kind `modified` is the time of this item
    if (known.get('modified')?.kind === 'item' && changes.modified === undefined) {
      changes = { ...changes, modified: src.timeNs }
    }

    const encoded: Record<string, Json> = {}
    for (const [name, value] of Object.entries(changes)) {
      if (value === undefined || def.hidden?.includes(name)) continue
      const field = known.get(name)
      if (!field) throw new Error(`${def.type}: unknown field "${name}" in item`)
      encoded[name] = value === null ? null : field.encode(value)
    }

    const live = await ctx.store.get(ctx.trx, def, entryId, src.height)
    // a restart item has no previous values; its routes still see the state it removes or replaces
    const current = src.origin === 'GENESIS' ? null : live
    const previous: Record<string, Json> = {}
    if (current) {
      for (const name of Object.keys(encoded)) {
        const stored = current.fields[name]
        previous[name] = stored === null || stored === undefined ? null : (known.get(name)?.encode(stored) ?? null)
      }
    }

    const entry: Version = {
      entryId,
      key,
      validFrom: src.height,
      validTo: null,
      fields: { ...(live?.fields ?? {}), ...changes },
    }
    const routing = await def.route(ctx, entry, src)

    const msg = batch?.msg ?? null
    const ante = batch?.ante ?? false
    const signer = ante ? null : (batch?.signer ?? signerOf(msg))
    let corporationId: string | null = null
    if (!ante && batch && src.origin !== 'END_BLOCK' && src.origin !== 'GENESIS') {
      const lookup = async (address: string) =>
        this.options.corporationOf ? this.options.corporationOf(ctx.trx, address, src.height) : null
      const named = await namedCorporation(msg, lookup)
      corporationId = named.id
      if (!named.named && signer !== null) corporationId = await lookup(signer)
    }

    const attributes: Record<string, string> = {}
    for (const [name, value] of Object.entries(event?.attrs ?? {})) {
      if (!EXCLUDED_ATTRIBUTES.has(name)) attributes[name] = value
    }

    const id = await this.allocate(ctx.trx)
    const item: ActivityItem = {
      id,
      height: src.height,
      timeNs: src.timeNs,
      origin: src.origin as Origin,
      txHash: batch?.txHash ?? null,
      msgIndex: batch?.msgIndex ?? null,
      proposalId: batch?.proposalId ?? null,
      msg: msg ? shortMsgName(msg.typeUrl) : null,
      msgTypeUrl: msg ? msg.typeUrl : null,
      msgType: msg ? msgTypeOf(msg.typeUrl) : null,
      message: msg ? (proposalMessage(src.origin, batch, event) ?? this.messageJson(msg)) : null,
      signer,
      corporationId,
      eventModule: event ? event.module : null,
      eventType: event ? event.type : null,
      attributes,
      entityType: def.type,
      entityKey: key,
      changes: encoded,
      previous,
      routing: {
        ...routing,
        exchangeId: routing.exchangeId ?? exchangeIdOf(batch),
        accounts: [
          ...new Set([...routing.accounts, ...messageAccounts(signer, msg)].map((a) => a.toLowerCase())),
        ].sort(),
      },
    }
    this.buffer.push(item)
    return item
  }

  async flush(trx: Trx): Promise<ActivityItem[]> {
    const items = this.buffer
    this.buffer = []
    for (let at = 0; at < items.length; at += INSERT_CHUNK) {
      const rows = items.slice(at, at + INSERT_CHUNK).map(toRow)
      await trx('activity_items').insert(rows)
    }
    return items
  }

  private async allocate(trx: Trx): Promise<number> {
    if (this.nextId === null) {
      const { rows } = await trx.raw('SELECT COALESCE(max(id), 0) AS m FROM activity_items')
      this.nextId = toRowNumber(rows[0].m) + 1
    }
    return this.nextId++
  }
}

const json = (value: unknown): string | null => (value === null || value === undefined ? null : jsonText(value))

function toRow(item: ActivityItem): Record<string, unknown> {
  const r = item.routing
  return cleanRow({
    id: String(item.id),
    height: String(item.height),
    time_ns: item.timeNs.toString(),
    origin: item.origin,
    tx_hash: item.txHash,
    msg_index: item.msgIndex,
    proposal_id: item.proposalId,
    msg: item.msg,
    msg_type_url: item.msgTypeUrl,
    msg_type: item.msgType,
    message: json(item.message),
    signer: item.signer,
    corporation_id: item.corporationId,
    event_module: item.eventModule,
    event_type: item.eventType,
    attributes: json(item.attributes),
    entity_type: item.entityType,
    entity_key: item.entityKey,
    changes: json(item.changes),
    previous: json(item.previous),
    vs_ids: r.vsIds.map(String),
    corporation_ids: r.corporationIds.map(String),
    corp_all: r.corpAll,
    vid_refs: r.vidRefs.map(String),
    accounts: [...r.accounts],
    exchange_id: r.exchangeId,
    network: r.network,
  })
}
