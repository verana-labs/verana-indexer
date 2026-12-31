import { type EntryActionFields, entryActionFieldsAt, type ReadPoint, StateReads } from '../../modules/ac/derived'
import { type Body, param, parseUint64, type RouteCtx, responseTimeNs } from '../framework'

// `for_corporation_id` of Get Accreditation, List Accreditations and Pending Flat
export const FOR_CORPORATION = param('for_corporation_id', parseUint64)

export async function readPointOf(ctx: RouteCtx): Promise<ReadPoint> {
  return { height: ctx.height, timeNs: await responseTimeNs(ctx), head: ctx.view.current }
}

const held = new WeakMap<RouteCtx, Promise<StateReads>>()

// The state reads of a request, shared by everything that renders its entries
export function stateReadsOf(ctx: RouteCtx): Promise<StateReads> {
  let reads = held.get(ctx)
  if (!reads) {
    reads = readPointOf(ctx).then((point) => new StateReads(ctx.db, point))
    held.set(ctx, reads)
  }
  return reads
}

// The action fields in the order of the spec, after the fields already in the body
export function setActionFields(body: Body, fields: EntryActionFields): void {
  body.creation_path = fields.creation_path
  body.corporation_available_actions = fields.corporation_available_actions
  body.validator_available_actions = fields.validator_available_actions
  body.controller_available_actions = fields.controller_available_actions
  if (fields.available_actions !== undefined) body.available_actions = fields.available_actions
  if (fields.unavailable_actions !== undefined) body.unavailable_actions = fields.unavailable_actions
}

// Adds the action fields to entries already rendered; `forCorporation` is the request's `for_corporation_id`
export async function addActionFields(
  ctx: RouteCtx,
  entries: { id: number; body: Body }[],
  forCorporation?: bigint
): Promise<void> {
  const fields = await entryActionFieldsAt(
    ctx.db,
    entries.map((e) => e.id),
    await readPointOf(ctx),
    forCorporation,
    await stateReadsOf(ctx)
  )
  for (const e of entries) {
    const f = fields.get(e.id)
    if (f) setActionFields(e.body, f)
  }
}
