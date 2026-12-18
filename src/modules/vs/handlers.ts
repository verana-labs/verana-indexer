import { writeEntity } from '../../core/activity/write_entity'
import { parseTimeNs } from '../../core/decode/time'
import { canonicalJson } from '../../core/encode'
import { type ChainEvent, type Fields, type Handler, type HandlerCtx } from '../../core/types'
import { addVerifiableServiceRegistered } from '../stats/m7_metrics'
import { VERIFIABLE_SERVICE } from './entities'
import { configFields, configOfMessage, EMPTY_CONFIG } from './values'
import { closeVidRow, openRowOf, openVidRow } from './vid_history'

function attr(event: ChainEvent, name: string): string {
  const value = event.attrs[name]
  if (value === undefined) throw new Error(`${event.type}: attribute ${name} is missing`)
  return value
}

const idOf = (event: ChainEvent, name: string): number => {
  const n = Number(attr(event, name))
  if (!Number.isSafeInteger(n) || n <= 0) throw new RangeError(`${event.type}: ${name} is not an id`)
  return n
}

const same = (a: unknown, b: unknown): boolean => canonicalJson(a) === canonicalJson(b)

// The entry an event creates: `register_verifiable_service`, and the own entry of `create_corporation`, which carry
// the same attributes. The identifier row first: the item links it.
export async function createVerifiableService(ctx: HandlerCtx): Promise<void> {
  const { event } = ctx
  const id = idOf(event, 'vs_id')
  const now = parseTimeNs(attr(event, 'now'))
  const vid = attr(event, 'vid')
  await ctx.store.newEntry(ctx.trx, VERIFIABLE_SERVICE, String(id))
  await openVidRow(ctx.trx, { vsId: id, vid, at: now, height: ctx.block.height })
  await writeEntity(ctx, VERIFIABLE_SERVICE, id, String(id), {
    id,
    corporation_id: idOf(event, 'corporation_id'),
    vid,
    vs_account: (event.attrs.vs_account ?? '').toLowerCase(),
    ...configFields(configOfMessage(ctx.batch.msg)),
    created: now,
  })
}

// register_verifiable_service: the entry, counted
export const registerVerifiableService: Handler = async (ctx) => {
  await createVerifiableService(ctx)
  addVerifiableServiceRegistered(ctx)
}

// The account is the attribute (absent: cleared); an empty account or an empty message configuration clears the
// configuration. Only what changed is in the item, with `modified`; a budget-only change leaves just `modified`.
export const updateVerifiableService: Handler = async (ctx) => {
  const { event } = ctx
  const id = idOf(event, 'vs_id')
  const current = await ctx.store.get(ctx.trx, VERIFIABLE_SERVICE, id, ctx.block.height)
  if (!current) throw new Error(`vs/update_verifiable_service: entry ${id} is not indexed`)
  const account = (event.attrs.vs_account ?? '').toLowerCase()
  const next: Fields = {
    vs_account: account,
    ...configFields(account === '' ? EMPTY_CONFIG : configOfMessage(ctx.batch.msg)),
  }
  const changes: Fields = {}
  for (const [name, value] of Object.entries(next)) if (!same(value, current.fields[name])) changes[name] = value
  await writeEntity(ctx, VERIFIABLE_SERVICE, id, String(id), changes)
}

// Closes the open row of `former` and opens one for `vid`, also for a string the entry held before
export const rotateVerifiableIdentifier: Handler = async (ctx) => {
  const { event } = ctx
  const id = idOf(event, 'vs_id')
  const now = parseTimeNs(attr(event, 'now'))
  const vid = attr(event, 'vid')
  const open = await openRowOf(ctx.trx, id)
  if (!open || open.vid !== attr(event, 'former')) {
    throw new Error(`vs/rotate_verifiable_identifier: entry ${id} holds no open row for its former identifier`)
  }
  await closeVidRow(ctx.trx, {
    vsId: id,
    at: now,
    height: ctx.block.height,
    transitionUntil: parseTimeNs(attr(event, 'transition_until')),
  })
  await openVidRow(ctx.trx, { vsId: id, vid, at: now, height: ctx.block.height })
  await writeEntity(ctx, VERIFIABLE_SERVICE, id, String(id), { vid })
}
