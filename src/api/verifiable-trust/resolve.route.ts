import type { Resolver } from '../../resolver/eval'
import { isoOf } from '../../resolver/eval/util'
import { ecosystemMatchOf } from '../../resolver/state/ecosystem_match'
import { badRequest, defineRoute, notFound, type RouteCtx, responseTimeNs } from '../framework'
import { resolverAt } from './context'
import { parseResolveBody } from './request'
import type { EcosystemMatch } from './sections'
import { accreditationsSection, corporationSection, ecosystemsSection, statisticsSection } from './sections'

// How the DID matches the entry that identifies an ecosystem: directly, or as the former entry of a move in its window
async function ecosystemMatch(
  resolver: Resolver,
  did: string,
  ecosystemId: string,
  vsId: string
): Promise<EcosystemMatch | null> {
  const found = ecosystemMatchOf(
    await resolver.cx.rows(did),
    resolver.cx.time,
    vsId,
    (await resolver.cx.ecosystem(ecosystemId))?.moves ?? []
  )
  return (
    found && {
      match: found.match,
      transitionUntil: found.transitionUntil === null ? null : isoOf(found.transitionUntil),
    }
  )
}

async function resolve(ctx: RouteCtx): Promise<Record<string, unknown>> {
  const req = parseResolveBody(ctx.bodyText)
  const timeNs = await responseTimeNs(ctx)
  const resolver = await resolverAt(ctx.db, ctx.state, { height: ctx.height, timeNs, head: ctx.view.current })
  const outcome = await resolver.resolve({
    did: req.did,
    ...(req.vsId !== undefined ? { vsId: req.vsId } : {}),
    credentialClaims: req.credentialClaims,
    evidence: req.evidence,
    presentations: req.presentations,
    services: req.services,
    ...(req.issuerAuthorizations ? { issuerAuthorizations: req.issuerAuthorizations } : {}),
  })
  if (outcome.kind === 'not_found') throw notFound('no verifiable service held this identifier at or before the block')
  if (outcome.kind === 'bad_vs_id') throw badRequest('vsId names an entry that neither holds nor held this identifier')
  const body = outcome.body
  const vsId = body.vsId as string
  if (req.corporation) {
    body.corporation = await corporationSection(ctx, body.corporationId as string, req.corporation.governanceFramework)
  }
  if (req.accreditations)
    body.accreditations = await accreditationsSection(ctx, vsId, req.accreditations, req.statistics)
  if (req.ecosystems) {
    const entries = [...new Set((await resolver.cx.rows(req.did)).map((r) => r.vsId))]
    body.ecosystems = await ecosystemsSection(
      ctx,
      req.ecosystems,
      req.statistics,
      (ecosystemId, ecoVsId) => ecosystemMatch(resolver, req.did, ecosystemId, ecoVsId),
      entries
    )
  }
  if (req.statistics) body.statistics = await statisticsSection(ctx, vsId)
  return body
}

export default defineRoute({
  path: '/v5/verifiable-trust/resolve',
  methods: ['POST'],
  rawBody: true,
  echoBlockHeight: false,
  response: 'ResolveResponse',
  handler: resolve,
})
