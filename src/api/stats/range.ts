import { encodeInt64, encodeTimeNs } from '../../core/encode'
import { rangeTotals } from '../../modules/stats/aggregate'
import { explicitRun, runsOf, type TileRun, tileRange } from '../../modules/stats/buckets'
import type { Granularity } from '../../modules/stats/metrics'
import { STAT_METRIC_NAMES, zeroValues } from '../../modules/stats/metrics'
import { lit, rowsAtHeightSql, runsCondition } from '../../modules/stats/rows_sql'
import { type Body, badRequest, RawBody, type RouteCtx, serialize } from '../framework'
import { DeadlineError } from '../framework/errors'
import { renderStatsJson, renderTotal, requireEntities, safeId } from './shared'

const SLICE = 1000

const yieldLoop = (): Promise<void> => new Promise((resolve) => setImmediate(resolve))

// The rows of the entities in the runs, as the index held them after `height`: grouped by entity in the order given, then
// by bucket start
async function bucketRows(
  ctx: RouteCtx,
  kind: string,
  ids: number[],
  runs: TileRun[]
): Promise<Record<string, string>[]> {
  const where = `r.entity_type = '${kind}' AND r.entity_id IN (${ids.map((i) => lit(i)).join(', ')}) AND (${runsCondition(runs)})`
  const inner = rowsAtHeightSql(ctx.height, STAT_METRIC_NAMES, where)
  const order = `array_position(ARRAY[${ids.map((i) => lit(i)).join(', ')}]::int8[], x.entity_id)`
  const { rows } = await ctx.db.raw(`SELECT x.* FROM (${inner}) x ORDER BY ${order}, x.bucket_ns, x.id`)
  return rows as Record<string, string>[]
}

// The JSON of the rows, a slice at a time so other requests run in between; abandoned when the request deadline passes
async function renderBuckets(ctx: RouteCtx, rows: Record<string, string>[]): Promise<string> {
  const parts: string[] = []
  for (let at = 0; at < rows.length; at += SLICE) {
    if (ctx.signal.aborted) throw new DeadlineError(ctx.config.retryAfterSeconds)
    parts.push(
      rows
        .slice(at, at + SLICE)
        .map(renderStatsJson)
        .join(',')
    )
    await yieldLoop()
  }
  if (ctx.signal.aborted) throw new DeadlineError(ctx.config.retryAfterSeconds)
  return parts.join(',')
}

// Buckets, totals or both over a time range for one or more entities of a type
export async function getStatsRange(ctx: RouteCtx): Promise<RawBody> {
  const p = ctx.params
  const kind: string = p.entity_type
  const from: bigint = p.timestamp_from
  const until: bigint = p.timestamp_until
  if (until <= from) throw badRequest('timestamp_until must be after timestamp_from')
  let ids: bigint[]
  if (kind === 'GLOBAL') {
    if (p.entity_ids !== undefined) throw badRequest('entity_ids must be absent for GLOBAL')
    ids = []
  } else {
    if (p.entity_ids === undefined || p.entity_ids.length === 0) throw badRequest(`entity_ids is required for ${kind}`)
    ids = [...new Map((p.entity_ids as bigint[]).map((i) => [i.toString(), i])).values()]
  }
  await requireEntities(ctx, kind, ids)

  let runs: TileRun[]
  let granularity: Granularity | null
  if (p.granularity !== undefined) {
    granularity = p.granularity
    runs = explicitRun(p.granularity, from, until)
  } else {
    const tiles = tileRange(from, until)
    const used = new Set(tiles.map((t) => t.granularity))
    granularity = used.size === 1 ? [...used][0] : null
    runs = runsOf(tiles)
  }

  const numeric = kind === 'GLOBAL' ? [0] : ids.map(safeId)
  const resultType: string = p.result_type
  const head: Body = {
    block_height: encodeInt64(ctx.height),
    granularity,
    timestamp_from: encodeTimeNs(from, 'sub'),
    timestamp_until: encodeTimeNs(until, 'sub'),
    entity_type: kind,
    entity_ids: ids.map(String),
    result_type: resultType,
  }
  let text = serialize(head).slice(0, -1)
  if (resultType !== 'TOTAL')
    text += `,"buckets":[${await renderBuckets(ctx, await bucketRows(ctx, kind, numeric, runs))}]`
  if (resultType !== 'BUCKETS') {
    const sums = await rangeTotals(ctx.db, { entityType: kind, entityIds: numeric, runs, height: ctx.height })
    const total: Record<string, unknown> = {}
    numeric.forEach((id, i) => {
      total[kind === 'GLOBAL' ? 'global' : ids[i].toString()] = renderTotal(sums.get(id) ?? zeroValues())
    })
    text += `,"total":${serialize(total)}`
  }
  return new RawBody(`${text}}`, 'application/json')
}
