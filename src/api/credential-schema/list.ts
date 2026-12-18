import { CS_ENUMS } from '../../modules/cs/enums'
import { ECS_KINDS } from '../../modules/cs/json_schema'
import { whereCounters } from '../exchange/counters'
import {
  applyIdPage,
  atHeight,
  defineRoute,
  enumParser,
  ParseError,
  param,
  parseBoolean,
  parseTimestamp,
  parseUint64,
  parseUint64OrZero,
  whereModifiedAfter,
} from '../framework'
import { schemasOfCorporation } from '../participants/live'
import { renderSchemas, versionOfRow } from './view'

// The standard list filters on counters: not available yet
const COUNTERS = [
  'accreditations',
  'accreditations_ecosystem',
  'accreditations_issuer_grantor',
  'accreditations_issuer',
  'accreditations_verifier_grantor',
  'accreditations_verifier',
  'accreditations_holder',
  'participations',
  'participations_ecosystem',
  'participations_issuer_grantor',
  'participations_issuer',
  'participations_verifier_grantor',
  'participations_verifier',
  'participations_holder',
  'tu',
  'ecosystem_slash_events',
]
const LATER = [...COUNTERS.flatMap((c) => [`min_${c}`, `max_${c}`])]

const SRI = /^sha384-[A-Za-z0-9+/]{64}$/

// `sha384-` and the 64 base64 characters of a 48 byte digest
const digestParser = (raw: string): string => {
  if (!SRI.test(raw)) throw new ParseError('must be sha384- and 64 base64 characters')
  return raw
}

const enumNames = Object.keys(CS_ENUMS) as (keyof typeof CS_ENUMS)[]

export default defineRoute({
  path: '/v5/credential-schema/list',
  response: 'CredentialSchema',
  pagination: 'id',
  later: LATER,
  params: [
    param('ecosystem_id', parseUint64),
    param('archived', parseBoolean),
    ...enumNames.map((name) => param(name, enumParser(CS_ENUMS[name]))),
    param('verifier_credential_schema_id', parseUint64),
    param('participant_corporation_id', parseUint64),
    param('json_schema_digest_sri', digestParser),
    param('ecs_kind', enumParser(ECS_KINDS)),
    param('modified_after', parseTimestamp),
    ...['issued', 'verified'].flatMap((n) => [
      param(`min_${n}`, parseUint64OrZero),
      param(`max_${n}`, parseUint64OrZero),
    ]),
  ],
  handler: async (ctx) => {
    if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
    const p = ctx.params
    const q = atHeight(ctx.db('credential_schema_v as v'), ctx.view, { alias: 'v', current: true }).select('v.*')
    if (p.ecosystem_id !== undefined) q.where('v.ecosystem_id', p.ecosystem_id.toString())
    if (p.archived !== undefined) q.where('v.archived', p.archived)
    for (const name of enumNames) if (p[name] !== undefined) q.where(`v.${name}`, p[name])
    if (p.verifier_credential_schema_id !== undefined) {
      q.whereRaw('v.verifier_credential_schema_ids @> ARRAY[?]::int8[]', [p.verifier_credential_schema_id.toString()])
    }
    if (p.participant_corporation_id !== undefined) {
      const held = schemasOfCorporation(ctx.view, p.participant_corporation_id)
      q.whereRaw(`v.entry_id IN (${held.text})`, held.bindings)
    }
    if (p.json_schema_digest_sri !== undefined) q.where('v.json_schema_digest_sri', p.json_schema_digest_sri)
    if (p.ecs_kind !== undefined) q.where('v.ecs_kind', p.ecs_kind)
    whereCounters(q, 'CREDENTIAL_SCHEMA', 'v.entry_id', ctx.height, p)
    if (p.modified_after !== undefined) whereModifiedAfter(q, 'v.modified', p.modified_after)
    const rows = (await applyIdPage(q, ctx.page, 'v.entry_id')) as Record<string, unknown>[]
    return { schemas: await renderSchemas(ctx.db, rows.map(versionOfRow), ctx.height) }
  },
})
