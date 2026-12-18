// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The M2 fake node with the route /ac/v1/beneficiaries: it answers what the test scripts, in the JSON shape of the
// node's Accreditation (string ids, "0" for no validator, Timestamp pointers), and records what it was asked.
import type { IncomingMessage, ServerResponse } from 'node:http'
import { M2FakeNode } from '../m2/_fake_node'
import type { AcState } from './_model'

export interface BenRequest {
  query: Record<string, string>
  height: string | undefined
}

export interface BenReply {
  status: number
  body: any
}

export type BenRule = (query: Record<string, string>, height: number | undefined) => BenReply

export class BenNode extends M2FakeNode {
  requests: BenRequest[] = []
  rule: BenRule = () => ({ status: 200, body: { accreditations: [] } })
  hang = false

  protected override handle(req: IncomingMessage, res: ServerResponse): void {
    const url = new URL(req.url ?? '/', 'http://x')
    if (url.pathname !== '/ac/v1/beneficiaries') {
      super.handle(req, res)
      return
    }
    this.paths.push(url.pathname)
    const query: Record<string, string> = {}
    for (const [k, v] of url.searchParams) query[k] = v
    const h = req.headers['x-cosmos-block-height']
    const height = Array.isArray(h) ? h[0] : h
    this.requests.push({ query, height })
    if (this.hang) return
    const r = this.rule(query, height === undefined ? undefined : Number(height))
    res.writeHead(r.status, { 'content-type': 'application/json' })
    res.end(JSON.stringify(r.body))
  }

  reset(): void {
    this.requests = []
    this.hang = false
    this.rule = () => ({ status: 200, body: { accreditations: [] } })
  }
}

// The answer of a node that has pruned every state below `lowest`
export const prunedBelow =
  (lowest: number, inner: BenRule): BenRule =>
  (q, h) =>
    h !== undefined && h < lowest
      ? {
          status: 500,
          body: { code: 2, message: `height ${h} is not available, lowest height is ${lowest}`, details: [] },
        }
      : inner(q, h)

// An entry in the node's JSON: ids as strings, "0" for no validator, a Timestamp left out or null when unset
export function nodeJson(st: AcState, omitNulls = false): Record<string, any> {
  const t = (v: string | null): string | null | undefined => (v === null && omitNulls ? undefined : v)
  const out: Record<string, any> = {
    id: st.id,
    schema_id: st.schema_id,
    role: st.role,
    vs_id: st.vs_id,
    created: st.created,
    effective_from: t(st.effective_from),
    effective_until: t(st.effective_until),
    validation_fees: st.validation_fees,
    issuance_fees: st.issuance_fees,
    verification_fees: st.verification_fees,
    validator_accreditation_id: st.validator_accreditation_id ?? '0',
    onboarding_state: st.onboarding_state,
    onboarding_exp: t(st.onboarding_exp),
    onboarding_last_state_change: st.onboarding_last_state_change,
    onboarding_fees: st.onboarding_fees,
    onboarding_deposit: st.onboarding_deposit,
    onboarding_funding_account: st.onboarding_funding_account,
    onboarding_summary_digest: st.onboarding_summary_digest,
    issuance_fee_discount: st.issuance_fee_discount,
    verification_fee_discount: st.verification_fee_discount,
    vua_reward_rate: st.vua_reward_rate,
  }
  for (const k of Object.keys(out)) if (out[k] === undefined) delete out[k]
  return out
}

// The node's input rules, as the stub applies them: exactly one issuer reference, at most one verifier reference, none
// of them for an issuance
export function formError(q: Record<string, string>): string | null {
  const issuer = ['issuer_accreditation_id', 'issuer_vs_id'].filter((k) => q[k] !== undefined && q[k] !== '0')
  const verifier = ['verifier_accreditation_id', 'verifier_vs_id'].filter((k) => q[k] !== undefined && q[k] !== '0')
  if (issuer.length !== 1) return 'exactly one of issuer_accreditation_id and issuer_vs_id is required'
  if (verifier.length > 1) return 'at most one verifier reference'
  if (verifier.length > 0 && q.verification !== 'true') return 'a verifier reference needs verification=true'
  return null
}
