// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Shared set-up and checks of the M2 specs.

import { withoutM5a1 } from '../../helper/m5a1_fields'
import { expectRegistryShape, type Milestone } from '../../helper/registry_shape'
import type { Derived } from '../m5b/_derived'
import { loadSchemas, worldsOfFiles } from '../m5b/_fixture'
import { corpJson, vsJson } from './_expected'
import { M2FakeNode } from './_fake_node'
import { type Api, dbName, startApi, syncRecording } from './_harness'
import { type Model, model } from './_model'
import { located, parseNs, SEG1, SEG2, seg1, seg2 } from './_recording'

export { M2FakeNode }

export interface Fx {
  db: string
  api: Api
  node: M2FakeNode
  m: Model
}

// Both segments of the M0 recording in one database, and the API over it with a fake node behind it
export async function open(tag: string, opts: { seg2?: boolean; paths?: string[]; m?: Model } = {}): Promise<Fx> {
  const db = dbName(tag)
  for (const p of opts.paths ?? [SEG1, ...(opts.seg2 === false ? [] : [SEG2])]) await syncRecording(db, p)
  const node = await new M2FakeNode().start()
  const api = await startApi(db, { proxy: node })
  const files = opts.paths ?? [SEG1, ...(opts.seg2 === false ? [] : [SEG2])]
  const { d } = worldsOfFiles(`m2spec:${files.join('|')}`, files)
  await loadSchemas({ api, d })
  const m = opts.m ?? model()
  derivedOf.set(m, d)
  return { db, api, node, m }
}

export async function close(fx: Fx | undefined): Promise<void> {
  await fx?.api.close()
  await fx?.node.stop()
}

export const LAST = 961
export const SEG1_LAST = 918

// Heights of the events of a module and type in the recordings, ascending
export function heightsOf(module: string | null, type: string): number[] {
  const out: number[] = []
  for (const c of [seg1(), seg2()]) {
    for (const b of c.blocks) {
      if (located(b).some((l) => l.ev.type === type && l.ev.module === module)) out.push(b.height)
    }
  }
  return out
}

// A response object holds the M2 fields and no field of a later milestone (the registry), nothing it does not list
export function shape(object: string, body: unknown, milestone: Milestone = 'M2', optional: string[] = []): void {
  // from M5b on the object is checked whole
  const checked = milestone === 'M5b' || milestone === 'M6' ? body : withoutM5a1(object, body)
  expectRegistryShape(object, checked, { milestone, closed: true, optional })
}

// The registry objects of the M2 responses
export const OBJECTS = {
  vs: 'VerifiableService',
  vsGetByVid: 'GetVerifiableServiceResponse',
  vidMatch: 'VidMatch',
  idRow: 'IdentifierHistoryRow',
  corp: 'Corporation',
  corpList: 'ListCorporationsResponse',
  group: 'CorporationGroup',
  membership: 'CorporationMembership',
  proposal: 'Proposal',
  vote: 'Vote',
  council: 'Council',
  seat: 'ValidatorSeat',
  validatorRef: 'ValidatorRef',
} as const

export const enc = encodeURIComponent

const ns = (t: string): bigint => parseNs(t)

// The fields of later milestones the M2 model does not hold: ecosystems (M3a) and roles (M5a1)
export const withoutEcosystems = ({
  ecosystem_ids: _e,
  controlled_ecosystem_ids: _c,
  roles: _r,
  trust_deposit: _t,
  resolved_names: _n,
  trust_data: _d,
  ...rest
}: any): any => rest

// The fee grant of a VerifiableService, which M4 serves
export const withoutFeeAllowance = ({ fee_allowance: _f, ...rest }: any): any => rest

// The governance framework fields of a corporation, which M3b serves
const GF_FIELDS = [
  'active_version',
  'accepted_ngf_version',
  'acceptance_deadline',
  'ngf_pending',
  'ngf_in_grace',
  'versions',
]
// The delegate count, which M4 serves, and the exchange counters, which M6 serves
const M4_FIELDS = ['delegate_count', 'issued', 'verified']
export const withoutGf = (o: any): any =>
  Object.fromEntries(Object.entries(o).filter(([k]) => !GF_FIELDS.includes(k) && !M4_FIELDS.includes(k)))

// The sponsorship fields of a corporation, which M4 serves; the M2 model holds no sponsorship
export const withoutSponsorship = ({ sponsor_corporation_id: _s, sponsorship_active: _a, ...rest }: any): any => rest

// A VerifiableService object against the model. `modified` also counts the items of later milestones (de and ac events
// on the entry), so for an entry with such events it may only be later than the M2 items give.
export function expectVs(m: Model, actual: any, id: string, h: number, budget: any = null): void {
  const { modified: want, ...rest } = vsJson(m, id, h)
  const { modified, ...got } = withoutFeeAllowance(withoutGf(withoutEcosystems(actual)))
  expect(got).toEqual({ ...rest, budget })
  if (m.laterVs.has(id)) expect(ns(modified) >= ns(want)).toBe(true)
  else expect(modified).toBe(want)
}

// The accreditation counters of a corporation, from the model of the recordings
const derivedOf = new WeakMap<Model, Derived>()
export function corpCounters(m: Model, id: string, h: number): any {
  const d = derivedOf.get(m) as Derived
  return { ...d.corpCounters(id, h), pending_validations: d.tasksOf(id, h).length }
}

// The fake node serves the second chain only and answers an empty balance for an account it holds none for
export function expectCorp(m: Model, actual: any, id: string, h: number): void {
  const { modified: want, ...rest } = corpJson(m, id, h)
  const { modified, ...got } = withoutSponsorship(withoutGf(withoutEcosystems(actual)))
  expect(got).toEqual({ ...rest, ...corpCounters(m, id, h), spendable_balance: h > SEG1_LAST ? [] : null })
  if (m.laterCorps.has(id)) expect(ns(modified) >= ns(want)).toBe(true)
  else expect(modified).toBe(want)
}

// The first height at or after `from` whose block time is not before `time`
export function firstAtOrAfter(m: Model, time: string, from: number): number {
  for (let h = from; h <= LAST; h++) if (m.timeNs(h) >= parseNs(time)) return h
  throw new Error(`no block at or after ${time}`)
}

// A Proposal; voter_vote is in the response only with vote_of
export function shapeProposal(body: any): void {
  expectRegistryShape('Proposal', body, { milestone: 'M2', closed: true, optional: ['voter_vote'] })
}
