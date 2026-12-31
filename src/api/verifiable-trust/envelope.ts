// The VT Summary Envelope: the `trust_data` of an entry's current identifier, built by the resolver that Resolve uses
import type { Resolver } from '../../resolver/eval'
import type { TrustRequest, TrustSection } from '../trust/params'

type Json = Record<string, unknown>

const CORE = [
  'did',
  'vsId',
  'corporationId',
  'trusted',
  'evaluatedAtTime',
  'evaluatedAtBlock',
  'expiresAtTime',
  'failure',
] as const

const carries = (entry: unknown, types: readonly string[]): boolean => {
  const type = (entry as { type?: unknown }).type
  return Array.isArray(type) ? type.some((t) => types.includes(String(t))) : types.includes(String(type))
}

const former = (c: Json): boolean =>
  (c.issuer as Json | undefined)?.match === 'FORMER' || (c.subject as Json | undefined)?.match === 'FORMER'

// The envelope of the entry's identifier at the resolver's block; null when the entry does not exist there
export async function trustDataOf(resolver: Resolver, vsId: string, req: TrustRequest): Promise<Json | null> {
  const entry = await resolver.cx.entry(vsId)
  if (!entry) return null
  const has = (s: TrustSection): boolean => req.sections.has(s)
  const out = await resolver.resolve({
    did: entry.currentVid,
    vsId,
    evidence: has('evidence'),
    presentations: has('services'),
    services: has('services'),
  })
  if (out.kind !== 'ok') return null
  const body = out.body
  const data: Json = {}
  for (const name of CORE) data[name] = body[name]
  const credentials = body.credentials as Json[]
  if (req.full) data.credentials = credentials
  if (has('identity') || has('reasons')) {
    const pe = await resolver.ev.pair({ did: entry.currentVid, vsId })
    const results = await resolver.ev.results(pe)
    if (has('identity')) {
      const render = async (c: typeof pe.sc): Promise<Json | null> => {
        const found = results.find((r) => r.local === c)
        return c && found ? resolver.credentialJson(found, { credentialClaims: true, evidence: has('evidence') }) : null
      }
      data.identity = {
        service: await render(pe.sc),
        controller: await render(pe.idc),
      }
    }
    if (has('reasons')) {
      const rendered = await Promise.all(
        results.map((r) =>
          resolver.credentialJson(r, { credentialClaims: req.claims === true, evidence: has('evidence') })
        )
      )
      data.reasons = { credentials: rendered.filter((c, i) => results[i].trusted !== true || former(c)) }
    }
  }
  if (has('services')) {
    const services = body.services as Json[]
    data.services =
      req.serviceTypes === null ? services : services.filter((s) => carries(s, req.serviceTypes as string[]))
    data.presentations = body.presentations
  }
  if (has('evidence')) data.evidence = body.evidence
  return data
}
