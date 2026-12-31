import { encoders } from '../../core/encode'
import { policyOfCorporation } from '../../core/store/policy_map'
import { VALIDATOR } from '../../modules/poa/entities'
import { SEATED, UNBONDED, UNBONDING } from '../../modules/poa/seats'
import { applyIdPage, atHeight, defineRoute, enumParser, param, parseBoolean, parseUint64 } from '../framework'
import { KEY_PARSERS } from '../indexer/entity_keys'
import { enrich, trustParams, trustRequestOf, trustRequires, vsIdsOfCorporations } from '../trust'
import { corporationsOf, councilAt } from './lookup'
import { validatorRef } from './refs'

type Row = Record<string, unknown>

const encode = (name: string, value: unknown) => {
  const field = VALIDATOR.fields.find((f) => f.name === name)
  if (!field) throw new Error(`VALIDATOR has no field ${name}`)
  return field.encode(value)
}

export const listValidators = defineRoute({
  path: '/v5/council/validators',
  pagination: 'id',
  requires: trustRequires,
  response: 'ValidatorSeat',
  params: [
    param('account', KEY_PARSERS.VALIDATOR),
    param('corporation_id', parseUint64),
    param('status', enumParser([SEATED, UNBONDING, UNBONDED])),
    param('jailed', parseBoolean),
    ...trustParams,
  ],
  handler: async (ctx) => {
    if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
    const trust = trustRequestOf(ctx.params)
    const { account, corporation_id: corporationId, status, jailed } = ctx.params
    const query = ctx
      .db('validator_seat_v as v')
      .join('validator_seat_keys as k', 'k.entry_id', 'v.entry_id')
      .select('v.*', 'k.key as account')
    atHeight(query, ctx.view, { alias: 'v', current: true })
    if (account !== undefined) query.where('k.key', account)
    if (corporationId !== undefined) {
      const policy = await policyOfCorporation(ctx.db, corporationId, ctx.height)
      query.where('k.key', policy === null ? '' : policy.policyAddress)
    }
    if (status !== undefined) query.where('v.status', status)
    if (jailed !== undefined) query.where('v.jailed', jailed)

    const rows = (await applyIdPage(query, ctx.page, 'v.entry_id')) as Row[]
    const accounts = rows.map((r) => r.account as string)
    const corporations = await corporationsOf(ctx.db, accounts, ctx.height)
    const council = await councilAt(ctx.db, ctx.height)
    const members = new Set(council?.members.map((m) => m.address) ?? [])

    const validators = rows.map((r) => ({
      id: encoders.int64(r.entry_id),
      validator: validatorRef(r.account as string, r.valoper as string, corporations.get(r.account as string) ?? null),
      status: r.status,
      jailed: r.jailed,
      council_member: members.has(r.account as string),
      tokens: r.tokens,
      added_at: encode('added_at', r.added_at),
      added_height: encode('added_height', r.added_height),
      add_proposal_id: encode('add_proposal_id', r.add_proposal_id),
      removed_at: encode('removed_at', r.removed_at),
      removed_height: encode('removed_height', r.removed_height),
      removal: r.removal,
      remove_proposal_id: encode('remove_proposal_id', r.remove_proposal_id),
      unbonded_at: encode('unbonded_at', r.unbonded_at),
      unbonded_height: encode('unbonded_height', r.unbonded_height),
    }))
    const entries = await vsIdsOfCorporations(
      ctx,
      validators.map((v) => v.validator.corporation_id)
    )
    await enrich(
      ctx,
      validators.map((body) => ({ body, vsId: entries.get(body.validator.corporation_id ?? '') ?? null })),
      { names: false, trust }
    )
    return { validators }
  },
})
