import { asChainProxy, type NodeAnswer } from '../../core/proxy'
import {
  type Body,
  badRequest,
  defineRoute,
  notFound,
  param,
  parseBoolean,
  parseUint64,
  parseUint64OrZero,
} from '../framework'
import { enrich, trustParams, trustRequestOf, trustRequires } from '../trust'
import { identityOf, normalizeEntry } from './beneficiaries_view'

type NodeEntry = Record<string, unknown>

// The parameters the node takes, in the order they are forwarded
const FORWARDED = [
  'schema_id',
  'verification',
  'issuer_accreditation_id',
  'issuer_vs_id',
  'verifier_accreditation_id',
  'verifier_vs_id',
] as const

// A reference is given when its id is set and not 0, as the node reads it
const given = (v: unknown): boolean => v !== undefined && String(v) !== '0'

// The reference form the node requires: one issuer reference, at most one verifier reference, none for an issuance
function checkReferenceForm(p: Record<string, unknown>): void {
  const issuer = [p.issuer_accreditation_id, p.issuer_vs_id].filter(given).length
  const verifier = [p.verifier_accreditation_id, p.verifier_vs_id].filter(given).length
  if (issuer !== 1) throw badRequest('exactly one of issuer_accreditation_id and issuer_vs_id is required')
  if (verifier > 1) throw badRequest('at most one of verifier_accreditation_id and verifier_vs_id is allowed')
  if (verifier > 0 && p.verification !== true) throw badRequest('a verifier reference requires verification=true')
}

export default defineRoute({
  path: '/v5/accreditation/beneficiaries',
  response: 'FindBeneficiariesResponse',
  params: [
    param('schema_id', parseUint64, { required: true }),
    param('verification', parseBoolean, { required: true }),
    param('issuer_accreditation_id', parseUint64OrZero),
    param('issuer_vs_id', parseUint64OrZero),
    param('verifier_accreditation_id', parseUint64OrZero),
    param('verifier_vs_id', parseUint64OrZero),
    ...trustParams,
  ],
  requires: trustRequires,
  handler: async (ctx) => {
    const trust = trustRequestOf(ctx.params)
    checkReferenceForm(ctx.params)
    const query = FORWARDED.filter((name) => ctx.params[name] !== undefined)
      .map((name) => `${name}=${ctx.params[name]}`)
      .join('&')
    const proxy = asChainProxy(ctx.proxy)
    const answer: NodeAnswer<{ accreditations?: NodeEntry[] }> = proxy
      ? await proxy.client.answer(`/ac/v1/beneficiaries?${query}`, ctx.height, { deadline: ctx.deadline })
      : { kind: 'unavailable' }
    if (answer.kind === 'invalid') throw badRequest(answer.message)
    if (answer.kind === 'notFound') throw notFound(answer.message)
    if (answer.kind === 'unavailable') return { accreditations: null }
    const nodeEntries = Array.isArray(answer.body.accreditations) ? answer.body.accreditations : []
    const entries = nodeEntries.map(normalizeEntry)
    const identities = await identityOf(ctx, entries)
    const bodies: Body[] = entries.map((e) => ({ ...e, ...identities.get(String(e.id)) }))
    await enrich(
      ctx,
      bodies.map((body) => ({ body, vsId: String(body.vs_id) })),
      { names: true, trust }
    )
    return { accreditations: bodies }
  },
})
