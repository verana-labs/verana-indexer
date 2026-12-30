// The envelopes of a block in the database: written in phase 2, read back as the pairs a stream or a List Changes sends
import { pgArray } from '../../core/pg_array'
import type { Db, Trx } from '../../core/types'
import { openState } from '../state'
import { pairsOfCorporation, recordBlock } from './recorder'
import { expandRecord } from './render'
import { sqlView } from './sql_reads'
import type { BlockRecord, BlockSources, GenesisSource, PairEnvelope, StoredTrigger, StreamEvent } from './types'

type Row = Record<string, unknown>

const json = (v: unknown): unknown => (typeof v === 'string' ? JSON.parse(v) : v)

export async function writeRecord(trx: Trx, height: number, record: BlockRecord): Promise<void> {
  const h = String(height)
  await trx('resolver_envelope').where('height', h).delete()
  await trx('resolver_envelope_corp').where('height', h).delete()
  const CHUNK = 500
  for (let at = 0; at < record.pairs.length; at += CHUNK) {
    await trx('resolver_envelope').insert(
      record.pairs.slice(at, at + CHUNK).map((p) => ({
        height: h,
        vs_id: p.vsId,
        did: p.did,
        channels: JSON.stringify(p.bits),
        triggers: JSON.stringify(p.triggers),
      }))
    )
  }
  if (record.corporations.length > 0) {
    await trx('resolver_envelope_corp').insert(
      record.corporations.map((c) => ({
        height: h,
        corporation_id: c.corporationId,
        channel: c.bit,
        triggers: JSON.stringify(c.triggers),
      }))
    )
  }
}

// The stored rows of a block, corporation-wide bits not yet expanded
export async function readRecord(db: Db, height: number): Promise<BlockRecord> {
  const h = String(height)
  const pairs = (await db('resolver_envelope')
    .where('height', h)
    .select('vs_id', 'did', 'channels', 'triggers')) as Row[]
  const corps = (await db('resolver_envelope_corp')
    .where('height', h)
    .orderBy('corporation_id')
    .select('corporation_id', 'channel', 'triggers')) as Row[]
  return {
    pairs: pairs.map((r) => ({
      did: String(r.did),
      vsId: String(r.vs_id),
      bits: json(r.channels) as PairEnvelope['bits'],
      triggers: json(r.triggers) as StoredTrigger[],
    })),
    corporations: corps.map((r) => ({
      corporationId: String(r.corporation_id),
      bit: r.channel as 'corporation' | 'corporationDeposit',
      triggers: json(r.triggers) as StoredTrigger[],
    })),
  }
}

// The pairs of a stored block with the corporation bits expanded to the pairs the corporation owned at the block
export async function readBlockPairs(db: Db, height: number): Promise<PairEnvelope[]> {
  const record = await readRecord(db, height)
  if (record.corporations.length === 0) return expandRecord(record, async () => [])
  const { context, point } = await openState(db, height, { beyondProcessed: true })
  const view = sqlView(db, point, context)
  return expandRecord(record, (c) => pairsOfCorporation(view, c))
}

// The events of a block, each once however many items it wrote, with the entries and corporations its items route to
export async function eventsOfBlock(db: Db, height: number): Promise<StreamEvent[]> {
  const rows = (await db('activity_items')
    .where('height', String(height))
    .whereNot('origin', 'GENESIS')
    .whereNotNull('event_module')
    .whereNotNull('event_type')
    .orderBy('id')
    .select('event_module', 'event_type', 'tx_hash', 'msg_index', 'attributes', 'vs_ids', 'corporation_ids')) as Row[]
  const out = new Map<string, StreamEvent & { vsIds: string[]; corporationIds: string[] }>()
  for (const r of rows) {
    const attrs = (json(r.attributes) as Record<string, string>) ?? {}
    const key = `${r.event_module}/${r.event_type}/${r.tx_hash ?? ''}/${r.msg_index ?? ''}/${JSON.stringify(attrs)}`
    let e = out.get(key)
    if (!e) {
      e = {
        module: String(r.event_module),
        type: String(r.event_type),
        txHash: r.tx_hash === null ? null : String(r.tx_hash),
        attrs,
        vsIds: [],
        corporationIds: [],
      }
      out.set(key, e)
    }
    for (const v of (r.vs_ids as unknown[]) ?? []) if (!e.vsIds.includes(String(v))) e.vsIds.push(String(v))
    for (const c of (r.corporation_ids as unknown[]) ?? []) {
      if (!e.corporationIds.includes(String(c))) e.corporationIds.push(String(c))
    }
  }
  return [...out.values()]
}

const idText = (v: unknown): string | null => (typeof v === 'string' && /^[1-9][0-9]*$/.test(v) ? v : null)

// The entries, corporations, ecosystems and digests the GENESIS items of a block name, by entity type; null when none
export async function genesisOfBlock(db: Db, height: number): Promise<GenesisSource[] | null> {
  const rows = (await db('activity_items')
    .where({ height: String(height), origin: 'GENESIS' })
    .orderBy('id')
    .select('entity_type', 'entity_key', 'changes', 'vs_ids', 'corporation_ids')) as Row[]
  if (rows.length === 0) return null
  const out = new Map<string, { vs: Set<string>; corp: Set<string>; eco: Set<string>; digests: Set<string> }>()
  const add = (set: Set<string>, v: unknown) => {
    const id = idText(typeof v === 'number' ? String(v) : v)
    if (id) set.add(id)
  }
  const changesOf = (r: Row) => (json(r.changes) as Record<string, unknown>) ?? {}
  // the item of an accreditation also reaches the validator's entry, and that of a removed one does not name its own
  const removed = rows.filter((r) => r.entity_type === 'ACCREDITATION' && changesOf(r).vs_id === undefined)
  const own = new Map<string, unknown>()
  if (removed.length > 0) {
    const held = (await db('accreditation_v')
      .whereRaw('entry_id = ANY(?::int8[])', [pgArray(removed.map((r) => String(r.entity_key)))])
      .distinct('entry_id', 'vs_id')) as Row[]
    for (const h of held) own.set(String(h.entry_id), h.vs_id)
  }
  for (const r of rows) {
    const type = String(r.entity_type)
    let g = out.get(type)
    if (!g) {
      g = { vs: new Set(), corp: new Set(), eco: new Set(), digests: new Set() }
      out.set(type, g)
    }
    const changes = changesOf(r)
    if (type === 'ACCREDITATION') add(g.vs, own.get(String(r.entity_key)))
    else for (const v of (r.vs_ids as unknown[]) ?? []) add(g.vs, String(v))
    for (const c of (r.corporation_ids as unknown[]) ?? []) add(g.corp, String(c))
    add(g.vs, changes.vs_id)
    add(g.corp, changes.corporation_id)
    add(g.eco, changes.ecosystem_id)
    if (type === 'VERIFIABLE_SERVICE') add(g.vs, r.entity_key)
    else if (type === 'CORPORATION') add(g.corp, r.entity_key)
    else if (type === 'ECOSYSTEM') add(g.eco, r.entity_key)
    else if (type === 'DIGEST') g.digests.add(String(changes.digest ?? r.entity_key))
  }
  return [...out].map(([entityType, g]) => ({
    entityType,
    vsIds: [...g.vs],
    corporationIds: [...g.corp],
    ecosystemIds: [...g.eco],
    digests: [...g.digests],
  }))
}

// The envelopes of block `height`, written inside the transaction that applies it: contents at the end of the block
// against the end of the block before
export async function recordEnvelopes(trx: Trx, height: number, fetches: readonly string[]): Promise<BlockRecord> {
  const sources: BlockSources = {
    genesis: await genesisOfBlock(trx, height),
    events: await eventsOfBlock(trx, height),
    fetches,
  }
  let cur: Awaited<ReturnType<typeof openState>>
  try {
    cur = await openState(trx, height, { beyondProcessed: true })
  } catch (error) {
    if (!(error instanceof RangeError)) throw error
    return { pairs: [], corporations: [] }
  }
  // a segment can start above the last block of the one before: that block is the state it starts from
  const last = (await trx('blocks').where('height', '<', String(height)).max('height as height').first()) as
    | Row
    | undefined
  let before = null
  if (last?.height != null) {
    try {
      const p = await openState(trx, Number(last.height), { beyondProcessed: true })
      before = sqlView(trx, p.point, p.context)
    } catch (error) {
      if (!(error instanceof RangeError)) throw error
    }
  }
  const record = await recordBlock(before, sqlView(trx, cur.point, cur.context), sources)
  await writeRecord(trx, height, record)
  return record
}
