import { genesisSource } from '../activity/item_writer'
import { hasModified } from '../activity/write_entity'
import { canonicalJson } from '../encode/canonical'
import { cleanText, jsonText } from '../encode/sanitize'
import type { Registry } from '../registry'
import { hasKeysTable, persistedFields } from '../store/entity_table'
import {
  type BlockCtx,
  type DecodedMsg,
  type EntityDef,
  type Fields,
  type GenesisInfo,
  type Json,
  type SeedCtx,
  type SeedRecord,
  type Trx,
} from '../types'

const PAGE = 500

export interface SeedEnv {
  registry: Registry
  ctx: BlockCtx
  genesis: GenesisInfo
  appState: unknown
}

const recordId = (r: SeedRecord): string => `${r.entityType}#${r.key}`

// read by the core, not by a module
const CORE_KEYS = new Set(['vpr_id', 'global_variables'])

// Top-level app_state keys that no module seeds, sorted
export function unseededKeys(appState: unknown, registry: Pick<Registry, 'seedOrder'>): string[] {
  if (appState === null || typeof appState !== 'object') return []
  const seeded = new Set(registry.seedOrder.map((m) => m.name))
  return Object.keys(appState)
    .filter((k) => !seeded.has(k) && !CORE_KEYS.has(k))
    .sort()
}

// Records of every module seeder, in the registry's topological order
export async function collectRecords(env: SeedEnv): Promise<SeedRecord[]> {
  const byType = new Map<string, SeedRecord[]>()
  const seen = new Set<string>()
  const all: SeedRecord[] = []
  const unseeded = unseededKeys(env.appState, env.registry)
  if (unseeded.length > 0)
    env.ctx.log.warn(`genesis app_state keys no module seeds: ${unseeded.join(', ')}`, { keys: unseeded })
  const seedCtx: SeedCtx = {
    trx: env.ctx.trx,
    genesis: env.genesis,
    store: env.ctx.store,
    items: env.ctx.items,
    metrics: env.ctx.metrics,
    log: env.ctx.log,
    seeded: (type) => byType.get(type) ?? [],
  }
  for (const mod of env.registry.seedOrder) {
    const records = await (mod.seed as NonNullable<typeof mod.seed>)(env.appState, seedCtx)
    for (const record of records) {
      if (seen.has(recordId(record))) throw new Error(`${mod.name}: seed record ${recordId(record)} appears twice`)
      seen.add(recordId(record))
      all.push(record)
      const list = byType.get(record.entityType)
      if (list) list.push(record)
      else byType.set(record.entityType, [record])
    }
  }
  for (const mod of env.registry.seedOrder) await mod.seedEffects?.(env.appState, seedCtx)
  return all
}

function defOf(env: SeedEnv, record: SeedRecord): EntityDef {
  const def = env.registry.defFor(record.entityType, record.key)
  if (!def) throw new Error(`seed record ${recordId(record)}: no entity of that type`)
  return def
}

// Writes the version at the genesis height; the GENESIS item comes first so its `previous` is `{}`
async function writeSeed(env: SeedEnv, def: EntityDef, entryId: number, record: SeedRecord): Promise<void> {
  const { ctx, genesis } = env
  await ctx.items.emit(
    genesisSource(ctx, genesis.initialHeight, genesis.genesisTimeNs),
    def,
    entryId,
    record.key,
    record.fields
  )
  const persisted = new Set(persistedFields(def).map((f) => f.name))
  const stored: Fields = {}
  for (const [name, value] of Object.entries(record.fields)) if (persisted.has(name)) stored[name] = value
  // the GENESIS item is the latest item of the entity
  if (hasModified(def)) stored.modified = genesis.genesisTimeNs
  await ctx.store.write(ctx.trx, def, entryId, genesis.initialHeight, stored)
}

// First seeding: one entry and one GENESIS item per record
export async function seedAll(env: SeedEnv): Promise<number> {
  const records = await collectRecords(env)
  for (const record of records) {
    const def = defOf(env, record)
    const entryId = await env.ctx.store.newEntry(env.ctx.trx, def, record.key)
    await writeSeed(env, def, entryId, record)
  }
  return records.length
}

const encodeField = (def: EntityDef, name: string, value: unknown): Json => {
  if (value === null || value === undefined) return null
  const field = def.fields.find((f) => f.name === name) ?? persistedFields(def).find((f) => f.name === name)
  return field ? field.encode(value) : (value as Json)
}

// Equal when every stored field the record names encodes to the same value; derived fields are not state
export function sameState(def: EntityDef, current: Fields, record: Fields): boolean {
  const persisted = new Set(persistedFields(def).map((f) => f.name))
  for (const [name, value] of Object.entries(record)) {
    if (!persisted.has(name) || def.hidden?.includes(name)) continue
    const a = canonicalJson(encodeField(def, name, value))
    const b = canonicalJson(encodeField(def, name, current[name]))
    if (a !== b) return false
  }
  return true
}

export interface CompareResult {
  unchanged: number
  created: number
  changed: number
  removed: number
}

// The entry of a record's key: the live one, and for an on-chain id also its tombstone (the node still stores an
// entry whose sweep was skipped)
async function entryOf(env: SeedEnv, def: EntityDef, key: string): Promise<number | null> {
  if (!hasKeysTable(def)) return /^\d+$/.test(key) ? Number(key) : null
  return env.ctx.store.liveKey(env.ctx.trx, def, key)
}

// Restart step 3: compare every record with the indexer's state after block initial_height - 1
export async function compareAll(env: SeedEnv): Promise<CompareResult> {
  const { ctx, genesis } = env
  const before = genesis.initialHeight - 1
  const records = await collectRecords(env)
  const result: CompareResult = { unchanged: 0, created: 0, changed: 0, removed: 0 }
  const defs = new Map<string, EntityDef>()
  const kept = new Map<string, Set<string>>()

  for (const record of records) {
    const def = defOf(env, record)
    defs.set(def.table, def)
    const keys = kept.get(def.table) ?? new Set<string>()
    keys.add(record.key)
    kept.set(def.table, keys)

    const entryId = await entryOf(env, def, record.key)
    const current = entryId === null ? null : await ctx.store.get(ctx.trx, def, entryId, before)
    if (entryId === null || current === null) {
      const id = await ctx.store.newEntry(ctx.trx, def, record.key)
      await writeSeed(env, def, id, record)
      result.created++
    } else if (sameState(def, current.fields, record.fields)) {
      result.unchanged++
    } else {
      await writeSeed(env, def, entryId, record)
      result.changed++
    }
  }

  for (const list of env.registry.entities.values()) for (const def of list) if (def.seeded) defs.set(def.table, def)
  for (const def of [...defs.values()].sort((a, b) => a.table.localeCompare(b.table))) {
    if (!def.deletable) continue
    result.removed += await removeAbsent(env, def, kept.get(def.table) ?? new Set(), before)
  }
  return result
}

// Live entries of a def that the export does not carry end at the genesis height
async function removeAbsent(env: SeedEnv, def: EntityDef, keep: Set<string>, before: number): Promise<number> {
  const { ctx, genesis } = env
  let removed = 0
  let after: number | undefined
  for (;;) {
    const page = await ctx.store.list(ctx.trx, def, {}, before, { limit: PAGE, after })
    if (page.length === 0) break
    after = page[page.length - 1].entryId
    for (const version of page) {
      if (keep.has(version.key)) continue
      const marker: Fields = {
        deleted: true,
        deleted_at: genesis.genesisTimeNs,
        deleted_height: genesis.initialHeight,
        end_reason: 'GENESIS_REMOVED',
        deleted_tx_hash: null,
      }
      await ctx.items.emit(
        genesisSource(ctx, genesis.initialHeight, genesis.genesisTimeNs),
        def,
        version.entryId,
        version.key,
        marker
      )
      const stored = hasModified(def) ? { ...marker, modified: genesis.genesisTimeNs } : marker
      await ctx.store.write(ctx.trx, def, version.entryId, genesis.initialHeight, stored)
      removed++
    }
    if (page.length < PAGE) break
  }
  return removed
}

type Any = Record<string, unknown> & { '@type'?: string }

// A genesis proposal message (proto JSON with @type) in the shape the decoder gives
export function genesisMsg(any: Any): DecodedMsg {
  const { '@type': typeUrl, ...value } = any
  const nested = value.msgs ?? value.messages
  const inner =
    Array.isArray(nested) &&
    (typeUrl === '/cosmos.authz.v1beta1.MsgExec' || typeUrl === '/cosmos.group.v1.MsgSubmitProposal')
      ? (nested as Any[]).map(genesisMsg)
      : null
  return { typeUrl: String(typeUrl), value, inner }
}

// x/group proposals of the genesis keep their messages for the executions that come later
export async function storeGenesisProposals(trx: Trx, appState: unknown, height: number): Promise<number> {
  const proposals = ((appState as { group?: { proposals?: unknown } } | null)?.group?.proposals ?? []) as {
    id: string
    group_policy_address?: string
    messages?: Any[]
  }[]
  let count = 0
  for (const p of proposals) {
    const messages = (p.messages ?? []).map(genesisMsg)
    await trx.raw(
      'INSERT INTO group_proposal_messages (proposal_id, messages, submitted_height, group_policy_address) VALUES (?, ?::jsonb, ?, ?) ON CONFLICT (proposal_id) DO NOTHING',
      [
        cleanText(String(p.id)),
        jsonText(messages),
        String(height),
        p.group_policy_address ? cleanText(p.group_policy_address) : null,
      ]
    )
    count++
  }
  return count
}
