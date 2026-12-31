import type { Knex } from 'knex'
import type { Phase2 } from '../core/apply/phase2'
import type { Db, Trx } from '../core/types'
import { toRowNumber } from '../core/types'
import { WORK_KIND, type WorkKind, type WorkPayload } from './work'

// A resolver_work row as the runner reads it
export interface StoredWork {
  id: number
  height: number
  kind: WorkKind
  entityType: string
  entityKey: string
  entryId: number | null
  payload: WorkPayload
}

// What the fetch wave brings back; hooks add their own fields
export interface FetchWave {
  // DIDs whose material was fetched at this block
  fetchedDids: number
}

// A DID evaluated for one entry
export interface Target {
  did: string
  vsId: number
}

export interface Outcome {
  target: Target
  // the stored evaluation changed
  changed: boolean
}

export interface WorkContext<F extends FetchWave> {
  height: number
  work: readonly StoredWork[]
  fetched: F
}

// The steps of phase 2, in order. `fetchWave` runs outside any transaction; the others run in the commit.
export interface ResolverHooks<F extends FetchWave = FetchWave> {
  fetchWave(db: Db, ctx: Omit<WorkContext<F>, 'fetched'>): Promise<F>
  // writes what the fetch wave brought, before anything is read
  persist(trx: Trx, ctx: WorkContext<F>): Promise<void>
  // the pairs to re-evaluate; the runner orders them
  targets(trx: Trx, ctx: WorkContext<F>): Promise<Target[]>
  reevaluate(trx: Trx, ctx: WorkContext<F>, target: Target): Promise<Outcome>
  // the envelopes of the block, after every re-evaluation
  envelopes(trx: Trx, ctx: WorkContext<F>, outcomes: readonly Outcome[]): Promise<void>
  // the envelopes of a block that has no other work, recorded by the commit of its batch
  stream?(trx: Trx, height: number): Promise<void>
}

export const noHooks: ResolverHooks = {
  async fetchWave() {
    return { fetchedDids: 0 }
  },
  async persist() {},
  async targets() {
    return []
  },
  async reevaluate(_trx, _ctx, target) {
    return { target, changed: false }
  },
  async envelopes() {},
}

export interface Prepared<F extends FetchWave = FetchWave> {
  work: StoredWork[]
  fetched: F
}

// Deterministic order of the re-evaluations of a block
export const byTarget = (a: Target, b: Target): number =>
  a.vsId - b.vsId || (a.did < b.did ? -1 : a.did > b.did ? 1 : 0)

type Row = Record<string, unknown>

export async function pendingWork(db: Db): Promise<StoredWork[]> {
  const rows = (await db('resolver_work').where('done', false).orderBy('id')) as Row[]
  return rows.map((r) => ({
    id: toRowNumber(r.id as string),
    height: toRowNumber(r.height as string),
    kind: r.kind as WorkKind,
    entityType: r.entity_type as string,
    entityKey: r.entity_key as string,
    entryId: r.entry_id === null ? null : toRowNumber(r.entry_id as string),
    payload: (typeof r.payload === 'string' ? JSON.parse(r.payload) : r.payload) as WorkPayload,
  }))
}

export class ResolverRunner<F extends FetchWave = FetchWave> implements Phase2<Prepared<F>> {
  constructor(
    private readonly db: Knex,
    private readonly hooks: ResolverHooks<F>
  ) {}

  // Outside any transaction: the fetch wave of the block's work
  async prepare(height: number): Promise<Prepared<F>> {
    const work = await pendingWork(this.db)
    const fetched = await this.hooks.fetchWave(this.db, { height, work })
    return { work, fetched }
  }

  // Inside the commit of a batch: the envelopes of its blocks that have no other work
  async recordStream(trx: Trx, heights: readonly number[]): Promise<void> {
    for (const height of heights) await this.hooks.stream?.(trx, height)
  }

  // Inside the transaction that moves processed_height
  async commit(trx: Trx, height: number, prepared: Prepared<F>): Promise<void> {
    const { work, fetched } = prepared
    const ctx: WorkContext<F> = { height, work, fetched }
    await this.hooks.persist(trx, ctx)
    const targets = (await this.hooks.targets(trx, ctx)).slice().sort(byTarget)
    const outcomes: Outcome[] = []
    for (const target of targets) outcomes.push(await this.hooks.reevaluate(trx, ctx, target))
    await this.hooks.envelopes(trx, ctx, outcomes)
    const bootstrap = work.filter((w) => w.kind === WORK_KIND.BOOTSTRAP)
    if (bootstrap.some((w) => fetched.fetchedDids > 0 || w.payload.replayed)) await markMaterialFrom(trx, height)
    if (work.length > 0) {
      await trx('resolver_work')
        .whereIn(
          'id',
          work.map((w) => String(w.id))
        )
        .update({ done: true, done_height: String(height) })
    }
  }
}

// The first bootstrap fetch after blocks that were indexed without material
async function markMaterialFrom(trx: Trx, height: number): Promise<void> {
  const first = await trx('segments').min('initial_height as h').first()
  if (first?.h === null || first?.h === undefined || height <= toRowNumber(first.h as string)) return
  await trx('indexer_state')
    .where('id', 1)
    .whereNull('material_from_height')
    .update({ material_from_height: String(height) })
}
