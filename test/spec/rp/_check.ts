// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Shared parts of the Check VS Account Message suites: the request, the entities of the recording as the API serves
// them, and the node's answers scripted from them.
import { nodeJson } from '../m5b/_ben_node'
import { expectOk, type Fx, getAt, pages } from './_fixture'

export const CHK = '/v5/verifiable-service/check'

export const MSG = {
  ISS: 'MSG_TYPE_RECORD_CREDENTIAL_ISSUANCE',
  PRES: 'MSG_TYPE_RECORD_CREDENTIAL_PRESENTATION',
  VAL: 'MSG_TYPE_VALIDATE_ONBOARDING',
  STORE: 'MSG_TYPE_STORE_DIGEST',
  REVOKE: 'MSG_TYPE_REVOKE_DIGEST',
  TRIG: 'MSG_TYPE_TRIGGER_RESOLVER',
} as const

export const URL_OF: Record<string, string> = {
  [MSG.ISS]: '/verana.ac.v1.MsgRecordCredentialIssuance',
  [MSG.PRES]: '/verana.ac.v1.MsgRecordCredentialPresentation',
  [MSG.VAL]: '/verana.ac.v1.MsgValidateOnboarding',
  [MSG.STORE]: '/verana.di.v1.MsgStoreDigest',
  [MSG.REVOKE]: '/verana.di.v1.MsgRevokeDigest',
  [MSG.TRIG]: '/verana.ac.v1.MsgTriggerResolver',
}

// The order of the reason table
export const ORDER = [
  'WRONG_STATE',
  'NGF_BLOCKED',
  'EGF_REQUIRED',
  'BARRED_IN_ECOSYSTEM',
  'PARTICIPATION_BARRED',
  'CORPORATION_BARRED',
  'VALIDATOR_NOT_ACTIVE',
  'COUNTERPARTY_BARRED',
  'NO_ACCREDITATION',
  'VS_ACCOUNT_NOT_AUTHORIZED',
  'BUDGET_EXCEEDED',
  'FEE_ALLOWANCE_EXHAUSTED',
  'GAS_LIMIT_EXCEEDED',
  'FEE_PAYER_INSUFFICIENT_FUNDS',
  'INSUFFICIENT_FUNDS',
  'NO_EXCHANGE_RATE',
  'PRESENTATION_DIGEST_REQUIRED',
  'REFERENCE_MISMATCH',
  'DIGEST_NOT_FOUND',
]

export type P = Record<string, string | number | boolean | undefined>

export const path = (p: P): string => {
  const q = new URLSearchParams()
  for (const [k, v] of Object.entries(p)) if (v !== undefined) q.set(k, String(v))
  return `${CHK}?${q.toString()}`
}

export const check = (fx: Pick<Fx, 'api'>, p: P, h?: number) => getAt(fx, path(p), h)

export const checkOk = async (fx: Pick<Fx, 'api'>, p: P, h?: number): Promise<any> => expectOk(await check(fx, p, h))

// A Decimal as a scaled integer, 18 places
export const D18 = /^[0-9]+\.[0-9]{18}$/
export function scaled(s: string): bigint {
  const [i, f = ''] = s.split('.')
  return BigInt(i) * 10n ** 18n + BigInt(f.padEnd(18, '0').slice(0, 18) || '0')
}

export interface World {
  h: number | undefined
  vs: Map<string, any>
  ac: Map<string, any>
  corps: Map<string, any>
  schemas: Map<string, any>
  digests: any[]
  sponsorships: any[]
  params: any
  gas: any
}

export async function world(fx: Fx, h?: number): Promise<World> {
  const byId = (rows: any[]) => new Map<string, any>(rows.map((r) => [r.id, r]))
  const vs = await pages(fx, '/v5/verifiable-service/list', 'verifiable_services', '', h)
  const ac = await pages(fx, '/v5/accreditation/list', 'accreditations', '', h)
  const corps = await pages(fx, '/v5/corporation/list', 'corporations', '', h)
  const schemas = await pages(fx, '/v5/credential-schema/list', 'schemas', '', h)
  const digests = await pages(fx, '/v5/digest/list', 'digests', '', h)
  const sponsorships = await pages(fx, '/v5/delegation/sponsorships', 'sponsorships', '', h)
  const params = expectOk(await getAt(fx, '/v5/trust-deposit/params', h)).params
  const gas = expectOk(await getAt(fx, '/v5/trust-deposit/gas-price', h))
  return {
    h,
    vs: byId(vs),
    ac: byId(ac),
    corps: byId(corps),
    schemas: byId(schemas),
    digests,
    sponsorships,
    params,
    gas,
  }
}

// What the node answers for the beneficiaries: these entries, in the node's JSON
export function beneficiaries(fx: Fx, rows: any[]): void {
  fx.node.rule = () => ({ status: 200, body: { accreditations: rows.map((r) => nodeJson(r)) } })
}

// The node holds a full budget for each entry that has one, and the balances every account needs
export function fund(fx: Fx, w: World, who: string[], amount = '1000000000000'): void {
  for (const a of who) fx.node.setBalance(a, { uvna: amount })
  for (const v of w.vs.values()) if (v.vs_account) fx.node.setBalance(v.vs_account, { uvna: amount })
}

export const policyOf = (w: World, corp: string): string => w.corps.get(corp).policy_address

// The entries of the recording the suites rely on, checked once so a failure of the set-up is not read as one of the
// method
export const E = {
  issuerVs: '43',
  issuerAcc: '8',
  verifierVs: '47',
  verifierAcc: '10',
  validatorVs: '41',
  applicant: '10',
  storeVs: '5',
  noAccountVs: '46',
  schema: '4',
}

// ceil(gas_limit x price) with the price a Decimal
export function networkFee(gas: bigint, price: string): string {
  const num = gas * scaled(price)
  const den = 10n ** 18n
  return ((num + den - 1n) / den).toString()
}
