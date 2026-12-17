import { encodeInt64 } from '../../core/encode'
import { DELETED_MARKER_FIELDS, type Fields, type Json } from '../../core/types'
import { ECOSYSTEM_BAR } from '../../modules/td/bars'
import { participationKey } from '../../modules/td/participation'
import { applyIdPage, type Body, badRequest, notFound, type RouteCtx } from '../framework'
import { barsAt } from './bar_rows'
import type { Row } from './ledger'
import { encodeOf, fieldsOf, latestDeposits, renderDeposits } from './view'

export const EXPAND = ['participations'] as const

const fieldsOfBar = (row: Row): Fields => fieldsOf(ECOSYSTEM_BAR, row)

const encode = (name: string, value: unknown): Json => encodeOf(ECOSYSTEM_BAR, name, value)

type Entry = { vs_id: string; schema_id: string; role: string }

// EcosystemBar objects in the order of the rows. With `expand` each participation is the ParticipationSummary of its
// key at the response block: the live deposit, else the latest deleted one.
export async function renderBars(ctx: RouteCtx, rows: Row[], expand: boolean): Promise<Body[]> {
  const bars = rows.map((row) => {
    const fields = fieldsOfBar(row)
    return { row, fields, entries: encode('participations', fields.participations) as unknown as Entry[] }
  })
  const summaries = new Map<string, Body>()
  if (expand) {
    const keys = bars.flatMap((b) =>
      b.entries.map((e) => participationKey({ vsId: Number(e.vs_id), schemaId: Number(e.schema_id), role: e.role }))
    )
    const found = await latestDeposits(ctx, keys)
    const rendered = await renderDeposits(ctx, [...found.values()], { full: false })
    const keyOf = [...found.keys()]
    keyOf.forEach((key, i) => void summaries.set(key, rendered[i]))
  }
  return bars.map(({ row, fields, entries }) => {
    const out: Body = {
      id: encodeInt64(row.entry_id as string),
      ecosystem_id: encode('ecosystem_id', fields.ecosystem_id),
      corporation_id: encode('corporation_id', fields.corporation_id),
      participations: expand
        ? entries.map(
            (e) =>
              summaries.get(participationKey({ vsId: Number(e.vs_id), schemaId: Number(e.schema_id), role: e.role })) ??
              null
          )
        : entries,
    }
    for (const name of DELETED_MARKER_FIELDS) out[name] = encode(name, fields[name])
    return out
  })
}

// TD-QRY-7: the live bar of the pair, else the latest cleared one
export async function getBar(ctx: RouteCtx): Promise<Body> {
  const { ecosystem_id: ecosystem, corporation_id: corporation } = ctx.params
  const row = await barsAt(ctx)
    .where({ 'b.ecosystem_id': String(ecosystem), 'b.corporation_id': String(corporation) })
    .orderBy([
      { column: 'b.deleted', order: 'asc' },
      { column: 'b.deleted_height', order: 'desc' },
      { column: 'b.entry_id', order: 'desc' },
    ])
    .first('b.*')
  if (!row) throw notFound(`corporation ${corporation} was never barred in ecosystem ${ecosystem}`)
  return { ecosystem_bar: (await renderBars(ctx, [row], ctx.params.expand === 'participations'))[0] }
}

// TD-QRY-8: the bars of an ecosystem or a corporation
export async function listBars(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const p = ctx.params
  if (p.ecosystem_id === undefined && p.corporation_id === undefined)
    throw badRequest('ecosystem_id or corporation_id is required')
  const q = barsAt(ctx).select('b.*')
  if (p.ecosystem_id !== undefined) q.where('b.ecosystem_id', String(p.ecosystem_id))
  if (p.corporation_id !== undefined) q.where('b.corporation_id', String(p.corporation_id))
  if (p.include_deleted !== true) q.where('b.deleted', false)
  const rows = (await applyIdPage(q, ctx.page, 'b.entry_id')) as Row[]
  return { ecosystem_bars: await renderBars(ctx, rows, p.expand === 'participations') }
}
