import { encodeTimeNs } from '../../core/encode'
import { columnOf, tableNames } from '../../core/store/entity_table'
import { type Db, toRowNumber } from '../../core/types'
import { readParams } from '../../modules/_params/params_route'
import { durationSeconds } from '../../modules/_values'
import { epochsWithStatus } from '../../modules/ds/payout_read'
import { EPOCH, epochExtras } from '../../modules/td/epoch'
import { type EpochState, epochStateAt, firstEpochState, nextEpochOf } from '../../modules/td/epoch_state'
import { EPOCH_LENGTH_NS, TD_PARAMS_ENTITY } from '../../modules/td/params'
import { declinePeg } from '../../modules/td/rounding'
import { applyIdPage, atHeight, type Body, badRequest, notFound, type RouteCtx, responseTimeNs } from '../framework'
import { blockAtOrBefore } from '../governance-framework/check'
import { dec, decOrNull, id, type Row, timeOrNull } from './ledger'

const NS = BigInt(1_000_000_000)

const seconds = (s: bigint): string => encodeTimeNs(s * NS, 'seconds')

async function stateOf(ctx: RouteCtx): Promise<EpochState> {
  const state = await epochStateAt(ctx.db, ctx.height)
  if (!state) throw notFound('no td state at this block')
  return state
}

// "<n>s", also with a fraction as the node writes it, to whole seconds
export const secondsOf = (text: unknown): bigint => durationSeconds(text, { truncate: true })

// The epoch length in nanoseconds, as the node uses it: the stored exact value, else the served whole seconds
const lengthNs = (served: unknown, exact: unknown): bigint =>
  typeof exact === 'string' && /^\d+$/.test(exact) ? BigInt(exact) : secondsOf(served) * NS

const timeAt = (ns: bigint): string => encodeTimeNs(ns, 'sub')

interface ParamsVersion {
  from: number
  to: number | null
  length: bigint
  rate: string
}

// The epoch length and decay rate in force at any block up to the response block, from the versions of the td params
async function paramVersions(db: Db, height: number): Promise<ParamsVersion[]> {
  const column = (name: string) => columnOf(TD_PARAMS_ENTITY.fields.find((f) => f.name === name) as never)
  const rows = (await db(`${tableNames(TD_PARAMS_ENTITY).versions} as v`)
    .where('v.valid_from', '<=', String(height))
    .orderBy('v.valid_from', 'asc')
    .select(
      'v.valid_from',
      'v.valid_to',
      `v.${column('epoch_length')} as len`,
      `v.${column(EPOCH_LENGTH_NS)} as exact`,
      `v.${column('tu_decay_rate')} as rate`
    )) as Row[]
  return rows.map((r) => ({
    from: toRowNumber(r.valid_from as string),
    to: r.valid_to === null ? null : toRowNumber(r.valid_to as string),
    length: lengthNs(r.len, r.exact),
    rate: String(r.rate),
  }))
}

const versionAt = (versions: ParamsVersion[], height: number): ParamsVersion | null =>
  versions.find((v) => v.from <= height && (v.to === null || v.to > height)) ?? null

// TD-QRY-9: the gas price of the epoch in progress
export async function getGasPrice(ctx: RouteCtx): Promise<Body> {
  const state = await stateOf(ctx)
  const params = await readParams(ctx, TD_PARAMS_ENTITY, [
    'network_gas_price',
    'epoch_length',
    EPOCH_LENGTH_NS,
    'max_gas_per_msg_type',
  ])
  if (!params) throw notFound('no parameters at this block')
  const epoch = nextEpochOf(state)
  return {
    network_gas_price: params.network_gas_price,
    network_gas_price_native: dec(state.gas),
    epoch: id(epoch),
    epoch_ends: timeAt(
      state.epochOrigin * NS + BigInt(epoch + 1) * lengthNs(params.epoch_length, params[EPOCH_LENGTH_NS])
    ),
    max_gas_per_msg_type: params.max_gas_per_msg_type,
  }
}

// TD-QRY-10: the closed epochs, newest first
export async function listEpochs(ctx: RouteCtx): Promise<Body> {
  const state = await stateOf(ctx)
  const params = await readParams(ctx, TD_PARAMS_ENTITY, ['epoch_length'])
  if (!params) throw notFound('no parameters at this block')
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const table = tableNames(EPOCH).versions
  const query = atHeight(ctx.db(`${table} as e`), ctx.view, { alias: 'e', current: true })
  const status = ctx.params.payout_status as string | undefined
  if (status !== undefined) query.whereIn('e.entry_id', epochsWithStatus(ctx.db, status, ctx.height))
  const rows = (await applyIdPage(query, ctx.page, 'e.entry_id').select('e.*')) as Row[]
  const body: Body = {
    epoch_origin: seconds(state.epochOrigin),
    epoch_length: params.epoch_length,
  }
  const versions = await paramVersions(ctx.db, ctx.height)
  // the epoch origin in force at each closed height: the state row at or below it, else the first one
  const heights = [...new Set(rows.map((r) => String(r.closed_height)))]
  const origins = new Map<string, bigint>()
  if (heights.length > 0) {
    const { rows: found } = (await ctx.db.raw(
      `SELECT h.height, COALESCE(s.epoch_origin, f.epoch_origin) AS epoch_origin
       FROM unnest(ARRAY[${heights.map(() => '?').join(', ')}]::int8[]) AS h(height)
       LEFT JOIN LATERAL (SELECT epoch_origin FROM td_epoch_state WHERE height <= h.height ORDER BY height DESC LIMIT 1) s ON true
       CROSS JOIN (SELECT epoch_origin FROM td_epoch_state ORDER BY height ASC LIMIT 1) f`,
      heights
    )) as { rows: Row[] }
    for (const o of found) origins.set(String(o.height), BigInt(o.epoch_origin as string))
  }
  const extras = await epochExtras(
    ctx.db,
    rows.map((r) => Number(r.entry_id)),
    ctx.height
  )
  body.epochs = rows.map((r) => {
    const closed = toRowNumber(r.closed_height as string)
    const length = (versionAt(versions, closed) as ParamsVersion).length
    const starts = (origins.get(String(r.closed_height)) as bigint) * NS + BigInt(String(r.entry_id)) * length
    return {
      epoch: id(r.entry_id),
      starts: timeAt(starts),
      ends: timeAt(starts + length),
      closed_height: id(r.closed_height),
      closed_at: timeOrNull(r.closed_at),
      tu_peg_value: dec(r.tu_peg_value),
      tu_decay_rate: dec(r.tu_decay_rate),
      applied_tu_decay_rate: decOrNull(r.applied_tu_decay_rate),
      network_gas_price_native: dec(r.network_gas_price_native),
      network_gas_price_native_target: decOrNull(r.network_gas_price_native_target),
      network_gas_price_error: r.network_gas_price_error ?? null,
      payout_error: r.payout_error ?? null,
      ...(extras.get(Number(r.entry_id)) ?? {}),
    }
  })
  return body
}

// TD-QRY-11: the peg after the last block at or before an instant
export async function getTuPegValue(ctx: RouteCtx): Promise<Body> {
  const responseTime = await responseTimeNs(ctx)
  const given = ctx.params.at as bigint | undefined
  const at = given ?? responseTime
  const first = ctx.state.segments[0]
  if (given !== undefined) {
    if (!first || given < first.genesisTimeNs) throw badRequest('at is before the genesis time')
    if (given > responseTime) throw badRequest('at is later than the time of the response block')
  }
  const block = given === undefined ? ctx.height : await blockAtOrBefore(ctx, at)
  const state = block === null ? await firstEpochState(ctx.db) : await epochStateAt(ctx.db, block)
  if (!state) throw notFound('no td state at this time')
  const height = block ?? state.height
  const params = await paramVersions(ctx.db, ctx.height)
  const version = versionAt(params, height) ?? versionAt(params, ctx.height)
  if (!version) throw notFound('no parameters at this time')
  const epoch = nextEpochOf(state)
  return {
    at: encodeTimeNs(at, 'sub'),
    tu_peg_value: dec(state.peg),
    last_closed_epoch: state.pegEpoch === null ? null : id(state.pegEpoch),
    updated_height: id(state.pegHeight),
    updated_at: encodeTimeNs(state.pegTimeNs, 'sub'),
    next_tu_peg_value: declinePeg(state.peg, version.rate),
    next_epoch_ends: timeAt(state.epochOrigin * NS + BigInt(epoch + 1) * version.length),
  }
}
