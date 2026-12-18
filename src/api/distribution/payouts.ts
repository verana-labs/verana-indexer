import { encodeTimeNs } from '../../core/encode'
import { tableNames } from '../../core/store/entity_table'
import { policyOfCorporation } from '../../core/store/policy_map'
import { type Coin, toNs } from '../../core/types'
import { EPOCH_PAYOUT } from '../../modules/ds/epoch_payout'
import { epochsWithStatus, payoutParts, statusOfParts, validatorTotals } from '../../modules/ds/payout_read'
import { VALIDATOR_PAYOUT_TABLE, validatorValoper } from '../../modules/ds/validator_payout'
import { EPOCH } from '../../modules/td/epoch'
import { corporationsOf } from '../council/lookup'
import { validatorRef } from '../council/refs'
import { applyIdPage, atHeight, type Body, type RouteCtx, upToHeight } from '../framework'
import { id, timeOrNull } from '../trust-deposit/ledger'

type Row = Record<string, unknown>

const encode = (name: string, value: unknown) => {
  const field = EPOCH_PAYOUT.fields.find((f) => f.name === name)
  if (!field) throw new Error(`EPOCH has no payout field ${name}`)
  return field.encode(value)
}

const coin = (amount: unknown): Coin => ({ denom: 'uvna', amount: String(amount) })

// DS-QRY-2: one row per closed epoch, the td row completed by its ds close
export async function listEpochPayouts(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const query = atHeight(ctx.db(`${tableNames(EPOCH).versions} as e`), ctx.view, { alias: 'e', current: true })
  const status = ctx.params.payout_status as string | undefined
  if (status !== undefined) query.whereIn('e.entry_id', epochsWithStatus(ctx.db, status, ctx.height))
  const rows = (await applyIdPage(query, ctx.page, 'e.entry_id').select('e.*')) as Row[]
  const epochs = rows.map((r) => Number(r.entry_id))
  const [parts, totals] = await Promise.all([
    payoutParts(ctx.db, epochs, ctx.height),
    validatorTotals(ctx.db, epochs, ctx.height),
  ])
  return {
    epochs: rows.map((r) => {
      const epoch = Number(r.entry_id)
      const ds = parts.get(epoch) ?? null
      const tdError = (r.payout_error as string | null) ?? null
      const paid = ds !== null && ds.skipped !== true
      const total = totals.get(epoch)
      const field = (name: string) => (ds === null ? null : encode(name, ds[name] ?? null))
      return {
        epoch: id(epoch),
        closed_height: id(r.closed_height),
        closed_at: timeOrNull(r.closed_at),
        payout_status: statusOfParts(ds, tdError),
        payout_error: tdError,
        epoch_blocks: field('epoch_blocks'),
        council_payout: field('council_payout'),
        foundation_payout: field('foundation_payout'),
        burned: field('burned'),
        council_payout_error: field('council_payout_error'),
        foundation_payout_error: field('foundation_payout_error'),
        burn_error: field('burn_error'),
        validators: paid ? (total?.count ?? 0) : 0,
        validator_payout_total: paid ? coin(total?.total ?? '0') : null,
      }
    }),
  }
}

// DS-QRY-3: one row per pay_validator event, in processing order
export async function listValidatorPayouts(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const { validator, corporation_id: corporationId, min_epoch: minEpoch, max_epoch: maxEpoch } = ctx.params
  const query = upToHeight(ctx.db(`${VALIDATOR_PAYOUT_TABLE} as p`), 'p.height', ctx.view)
  if (validator !== undefined) query.where('p.validator', validator as string)
  if (corporationId !== undefined) {
    const policy = await policyOfCorporation(ctx.db, corporationId, ctx.height)
    query.where('p.validator', policy === null ? '' : policy.policyAddress)
  }
  if (minEpoch !== undefined) query.where('p.epoch', '>=', String(minEpoch))
  if (maxEpoch !== undefined) query.where('p.epoch', '<', String(maxEpoch))
  const rows = (await applyIdPage(query, ctx.page, 'p.id').select('p.*')) as Row[]
  // the owner of the account is read at the response block, as for a validator seat
  const owners = await corporationsOf(
    ctx.db,
    rows.map((r) => r.validator as string),
    ctx.height
  )
  return {
    validator_payouts: rows.map((r) => ({
      id: id(r.id),
      epoch: id(r.epoch),
      height: id(r.height),
      time: encodeTimeNs(toNs(r.time_ns as string), 'sub'),
      validator: validatorRef(
        r.validator as string,
        validatorValoper(r.validator as string),
        owners.get(r.validator as string) ?? null
      ),
      signed_blocks: id(r.signed_blocks),
      member_blocks: id(r.member_blocks),
      seat_delay_blocks: id(r.seat_delay_blocks),
      validator_payout: coin(r.validator_payout),
      payout_error: (r.payout_error as string | null) ?? null,
    })),
  }
}
