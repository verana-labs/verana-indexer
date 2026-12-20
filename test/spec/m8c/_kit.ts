// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// The TRQP matrix world: one entry per condition state, schemas for every onboarding mode, a second ecosystem for recognition
import Ajv from 'ajv'
import addFormats from 'ajv-formats'
import type { Api } from '../m1b/_harness'
import { type AccreditationSpec, type CorporationSpec, type State, startWorldApi } from '../m8/_contract'
import { post, postRaw } from '../m8/_http'
import { readSchemaFile } from '../m8/_schemas'
import {
  addSchema,
  bech32Address,
  DID,
  HEAD,
  mkAccreditation,
  mkParticipation,
  mkService,
  snapshot,
  T,
  timeline,
  VPR,
  withProbe,
} from '../m8/_world'

export const AUTHORIZATION = '/v5/trqp/v2/authorization'
export const RECOGNITION = '/v5/trqp/v2/recognition'
export const PROFILE = '/v5/trqp/v2/profile'

export const ISSUER_MODES = [
  'ISSUER_ONBOARDING_MODE_OPEN',
  'ISSUER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS',
  'ISSUER_ONBOARDING_MODE_GRANTOR_ONBOARDING_PROCESS',
]
export const VERIFIER_MODES = [
  'VERIFIER_ONBOARDING_MODE_OPEN',
  'VERIFIER_ONBOARDING_MODE_CREDENTIAL',
  'VERIFIER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS',
  'VERIFIER_ONBOARDING_MODE_GRANTOR_ONBOARDING_PROCESS',
]
export const ROLES: AccreditationSpec['role'][] = [
  'ISSUER',
  'VERIFIER',
  'ISSUER_GRANTOR',
  'VERIFIER_GRANTOR',
  'ECOSYSTEM',
]
export const PEG = '2.500000000000000000'

export const resource = (n: string | number, vpr = VPR): string => `vpr:verana:${vpr}:cs:${n}`

export interface Variant {
  name: string
  did: string
  entryId: string
}

interface Plan {
  name: string
  state: AccreditationSpec['accreditationState']
  over?: Partial<AccreditationSpec>
  tu?: string
  slash?: boolean
  corpExcluded?: boolean
  bar?: boolean
  acceptance?: 'accepted' | 'in_grace' | 'not_accepted'
  none?: boolean
  extra?: boolean
}
const PLANS: Plan[] = [
  { name: 'ok', state: 'ACTIVE', tu: '0.050000000000000000' },
  { name: 'none', state: 'ACTIVE', none: true },
  { name: 'pending', state: 'PENDING', over: { effectiveFrom: null, effectiveUntil: null, recognized: false } },
  { name: 'expired', state: 'EXPIRED', over: { effectiveFrom: T(10), effectiveUntil: T(50), recognized: false } },
  { name: 'excluded', state: 'ACTIVE', over: { excludedAbove: true } },
  { name: 'participation_barred', state: 'BARRED', slash: true, tu: '0.050000000000000000' },
  { name: 'corporation_barred', state: 'BARRED', corpExcluded: true },
  { name: 'ecosystem_bar', state: 'ACTIVE', bar: true },
  { name: 'gf_not_accepted', state: 'ACTIVE', acceptance: 'not_accepted' },
  { name: 'gf_grace', state: 'ACTIVE', acceptance: 'in_grace' },
  { name: 'deleted', state: 'REVOKED', over: { deleted: true, endReason: 'REVOKED', recognized: false } },
  { name: 'renewal', state: 'ACTIVE', extra: true, tu: '0.333333333333333333' },
]

export const PRESENTING = { [DID.c]: ['3'] }

export interface Matrix {
  state: State
  variants: Variant[]
  schemaIds: string[]
  controllerEntry: Variant
}

export function matrixWorld(): Matrix {
  const s = withProbe()
  s.tuPeg = PEG
  const schemaIds: string[] = []
  let sid = 10
  for (const im of ISSUER_MODES)
    for (const vm of VERIFIER_MODES) {
      const id = String(sid++)
      addSchema(s, id, {
        issuerOnboardingMode: im,
        verifierOnboardingMode: vm,
        verifierCredentialSchemaIds: vm.endsWith('CREDENTIAL') ? ['3'] : [],
      })
      schemaIds.push(id)
    }
  const noMatch = String(sid++)
  addSchema(s, noMatch, {
    verifierOnboardingMode: 'VERIFIER_ONBOARDING_MODE_CREDENTIAL',
    verifierCredentialSchemaIds: ['4'],
  })
  schemaIds.push(noMatch)
  let accId = 100
  const variants: Variant[] = []
  const base = s.corporations[1]
  const give = (vsId: string, plan: Plan, corpId: string): void => {
    for (const schemaId of schemaIds) {
      if (plan.none) break
      for (const role of ROLES) {
        const mk = (over: Partial<AccreditationSpec>): void =>
          void s.accreditations.push(
            mkAccreditation(String(accId++), vsId, schemaId, role, {
              accreditationState: plan.state,
              ...plan.over,
              ...over,
            })
          )
        if (plan.extra) {
          mk({ accreditationState: 'REVOKED', deleted: true, endReason: 'REVOKED', recognized: false })
          mk({})
          mk({ accreditationState: 'PENDING', effectiveFrom: null, renewalPending: true, recognized: false })
        } else mk({})
        if (plan.tu)
          s.participations.push(
            mkParticipation(vsId, schemaId, role, {
              tu: plan.tu,
              fiatCost: plan.tu,
              ...(plan.slash ? { unrepaidSlash: '0.500000000000000000', slashCount: 1 } : {}),
            })
          )
      }
    }
    if (plan.bar) s.ecosystemBars.push({ ecosystemId: '1', corporationId: corpId })
  }
  PLANS.forEach((plan, i) => {
    const entryId = String(10 + i)
    const corpId = String(10 + i)
    const did = `did:web:v${i}.test`
    s.services.push({ ...mkService(entryId, corpId, did), vsAccount: bech32Address('verana', 20 + i) })
    const corp: CorporationSpec = {
      ...base,
      id: corpId,
      vsId: entryId,
      policyAddress: bech32Address('verana', 40 + i),
      deposit: {
        ...(base.deposit as NonNullable<CorporationSpec['deposit']>),
        ...(plan.corpExcluded ? { excluded: true } : {}),
      },
    }
    s.corporations.push(corp)
    if (plan.name === 'ok')
      s.services[s.services.length - 1].vids = [
        { vid: 'did:web:old.test', acquiredHeight: 10, replacedHeight: 80, transitionUntil: T(HEAD + 500) },
        { vid: did, acquiredHeight: 80, replacedHeight: null, transitionUntil: null },
      ]
    s.acceptances.push({
      ecosystemId: '1',
      corporationId: corpId,
      outcome: plan.acceptance ?? 'accepted',
      isController: false,
      versionInForce: 1,
      acceptedVersion: plan.acceptance === 'not_accepted' ? null : 1,
      acceptanceDeadline: plan.acceptance === 'in_grace' ? T(HEAD + 100) : null,
    })
    give(entryId, plan, corpId)
    variants.push({ name: plan.name, did, entryId })
  })
  // The controller (entry 1 of corporation 1) with every role, a bar against its own corporation, no acceptance row needed
  give('1', { name: 'controller', state: 'ACTIVE', tu: '0.050000000000000000', bar: true }, '1')
  s.acceptances = s.acceptances.map((a) => (a.corporationId === '1' ? { ...a, isController: true } : a))
  // Ecosystem 2 controlled through entry 4 (identifier rotated twice), a second entry of corporation 3
  s.services.push(mkService('9', '3', 'did:web:c2.test'))
  s.ecosystems.push({
    id: '2',
    vsId: '4',
    created: T(12),
    archived: true,
    activeVersion: 3,
    vsHistory: [
      { vsId: '3', fromHeight: 12, untilHeight: 60, transitionUntil: T(70) },
      { vsId: '4', fromHeight: 60, untilHeight: null, transitionUntil: null },
    ],
    issued: 0,
    verified: 0,
  })
  addSchema(s, '40', { ecosystemId: '2' })
  addSchema(s, '41', { ecosystemId: '2', archived: true })
  return { state: s, variants, schemaIds, controllerEntry: { name: 'controller', did: DID.ecs, entryId: '1' } }
}

export async function startMatrix(tag: string): Promise<{ api: Api; matrix: Matrix }> {
  const matrix = matrixWorld()
  const api = await startWorldApi(timeline([snapshot(HEAD, matrix.state)], { head: HEAD, firstHeight: 1 }), tag)
  return { api, matrix }
}

export const body = (over: Record<string, unknown> = {}): Record<string, unknown> => ({
  authority_id: DID.ecs,
  entity_id: DID.c,
  action: 'issue',
  resource: resource(10),
  ...over,
})
export const authorization = (
  api: Pick<Api, 'url'>,
  b: Record<string, unknown>,
  headers: Record<string, string> = {}
) => post(api, AUTHORIZATION, b, headers)
export const recognition = (api: Pick<Api, 'url'>, b: Record<string, unknown>, headers: Record<string, string> = {}) =>
  post(api, RECOGNITION, b, headers)
export { postRaw }

// The verana object of each method as a closed schema built from the profile descriptor
const profile = JSON.parse(readSchemaFile('trqp/profile.json').toString('utf8'))
const ajv = new Ajv({ strict: false, allErrors: true })
addFormats(ajv)
const closed = (props: Record<string, unknown>) =>
  ajv.compile({ type: 'object', properties: props, required: Object.keys(props), additionalProperties: false })
export const veranaOfAuthorization = closed(profile.response_extensions.verana.authorization)
export const veranaOfRecognition = closed(profile.response_extensions.verana.recognition)
export const errorsOf = (v: { errors?: { instancePath: string; message?: string }[] | null }): string =>
  (v.errors ?? []).map((e) => `${e.instancePath} ${e.message}`).join('; ')
