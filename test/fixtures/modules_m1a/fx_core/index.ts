import { tickSource } from '../../../../src/core/activity/item_writer'
import {
  defineModule,
  type EntityDef,
  type Fields,
  type HandlerCtx,
  type SeedRecord,
  type TickSource,
  type Trx,
} from '../../../../src/core/types'
import { COMPOSITE_ENTITY, NUMERIC_ENTITY, SINGLETON_ENTITY, TIME_ENDED_ENTITY } from '../../entities'
import { control } from '../control'

export const NUMERIC: EntityDef = { ...NUMERIC_ENTITY, seeded: true }
export const COMPOSITE = COMPOSITE_ENTITY
export const TIMED: EntityDef = { ...TIME_ENDED_ENTITY, seeded: true }
export const SINGLE = SINGLETON_ENTITY

const num = (v: string | undefined): number => Number(v ?? 0)

async function emitWrite(ctx: HandlerCtx, def: EntityDef, id: number, key: string, fields: Fields): Promise<void> {
  await ctx.items.emit(ctx, def, id, key, fields)
  await ctx.store.write(ctx.trx, def, id, ctx.block.height, fields)
}

const mark = (ctx: HandlerCtx): void => {
  control.order.push(
    `${ctx.block.height}:${ctx.batch.origin}:${ctx.batch.ante ? 'ante' : (ctx.batch.msgIndex ?? 'blk')}:${ctx.event.type}`
  )
}

const ended = (ctx: HandlerCtx, reason: string, at: bigint) => ({
  deleted: true,
  deleted_at: at,
  deleted_height: ctx.block.height,
  end_reason: reason,
  deleted_tx_hash: ctx.batch.txHash,
})

export const timedDue = async (trx: Trx): Promise<bigint | null> => {
  const row = await trx('fx_time_v').whereNull('valid_to').where('deleted', false).min('effective_until as m').first()
  const m = (row as { m: string | null } | undefined)?.m
  return m === null || m === undefined ? null : BigInt(m)
}

const timedTick = (name: string, expiry: boolean, endsEntries: boolean): TickSource => ({
  name,
  expiry,
  nextDue: (trx) => (endsEntries ? timedDue(trx) : Promise.resolve(null)),
  async run(ctx, height, timeNs, afterNs) {
    control.ticks.push({ source: name, height, timeNs, afterNs })
    if (!endsEntries) return
    const rows = (await ctx
      .trx('fx_time_v')
      .whereNull('valid_to')
      .where('deleted', false)
      .where('effective_until', '<=', timeNs.toString())
      .orderBy('entry_id')) as { entry_id: string; effective_until: string }[]
    for (const row of rows) {
      const id = Number(row.entry_id)
      const changes = {
        deleted: true,
        deleted_at: BigInt(row.effective_until),
        deleted_height: height,
        end_reason: 'EXPIRED',
        deleted_tx_hash: null,
      }
      await ctx.items.emit(tickSource(ctx, height, timeNs), TIMED, id, String(id), changes)
      await ctx.store.write(ctx.trx, TIMED, id, height, changes)
    }
  },
})

export default defineModule({
  name: 'fx_core',
  entities: [NUMERIC, COMPOSITE, TIMED, SINGLE],
  seedAfter: [],
  skips: ['vs/fx_skip'],
  ticks: [timedTick('fx_expiry', true, true), timedTick('fx_after', false, false)],
  seed(appState): SeedRecord[] {
    const fx = (appState as { fx?: { numeric?: Fields[]; timed?: Fields[]; single?: string } }).fx ?? {}
    const out: SeedRecord[] = []
    for (const n of fx.numeric ?? []) {
      out.push({ entityType: 'FX_NUMERIC', key: String(n.id), fields: { name: n.name, amount: n.amount ?? 0 } })
    }
    for (const t of fx.timed ?? []) {
      out.push({
        entityType: 'FX_TIME',
        key: String(t.id),
        fields: { effective_until: BigInt(t.until as string), state: 'ACTIVE' },
      })
    }
    if (fx.single !== undefined) out.push({ entityType: 'FX_SINGLETON', key: 'fx', fields: { value: fx.single } })
    return out
  },
  onRestart(_ctx, segment) {
    control.restarts.push({ seq: segment.seq, chainId: segment.chainId })
  },
  handlers: {
    async 'vs/fx_create'(ctx) {
      mark(ctx)
      const key = ctx.event.attrs.id
      const id = await ctx.store.newEntry(ctx.trx, NUMERIC, key)
      await emitWrite(ctx, NUMERIC, id, key, { name: ctx.event.attrs.name, amount: num(ctx.event.attrs.amount) })
    },
    async 'vs/fx_rename'(ctx) {
      mark(ctx)
      const id = Number(ctx.event.attrs.id)
      await emitWrite(ctx, NUMERIC, id, String(id), { name: ctx.event.attrs.name })
    },
    async 'vs/fx_delete'(ctx) {
      mark(ctx)
      const id = Number(ctx.event.attrs.id)
      await emitWrite(ctx, NUMERIC, id, String(id), ended(ctx, 'REVOKED', ctx.block.timeNs))
    },
    async 'vs/fx_grant'(ctx) {
      mark(ctx)
      const key = `${ctx.event.attrs.corp}/${ctx.event.attrs.delegate}`
      const live = await ctx.store.liveKey(ctx.trx, COMPOSITE, key)
      if (live !== null) await emitWrite(ctx, COMPOSITE, live, key, ended(ctx, 'REPLACED', ctx.block.timeNs))
      const id = await ctx.store.newEntry(ctx.trx, COMPOSITE, key)
      await emitWrite(ctx, COMPOSITE, id, key, { limit: num(ctx.event.attrs.limit) })
    },
    async 'vs/fx_timed'(ctx) {
      mark(ctx)
      const key = ctx.event.attrs.id
      const id = await ctx.store.newEntry(ctx.trx, TIMED, key)
      await emitWrite(ctx, TIMED, id, key, {
        effective_until: BigInt(ctx.event.attrs.until),
        state: 'ACTIVE',
      })
      ctx.scheduleAt(BigInt(ctx.event.attrs.until))
    },
    async 'vs/update_module_parameters'(ctx) {
      mark(ctx)
    },
    async 'vs/fx_ante'(ctx) {
      mark(ctx)
    },
    async 'vs/fx_log'(ctx) {
      mark(ctx)
    },
    async 'vs/fx_boom'(ctx) {
      mark(ctx)
      if (control.failAt.has(ctx.block.height)) throw new Error('boom')
      if (control.transientAt.delete(ctx.block.height))
        throw Object.assign(new Error('connection reset'), { code: 'ECONNRESET' })
    },
    async 'vs/fx_work'(ctx) {
      mark(ctx)
      await ctx.trx('resolver_work').insert({
        height: String(ctx.block.height),
        kind: 'TEST',
        entity_type: 'FX_NUMERIC',
        entity_key: ctx.event.attrs.id ?? '0',
      })
    },
    async 'vs/fx_metric'(ctx) {
      mark(ctx)
      ctx.metrics.add({ kind: 'GLOBAL', id: 0, metric: 'fx' }, num(ctx.event.attrs.delta))
    },
  },
})
