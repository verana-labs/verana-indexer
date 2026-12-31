import { encodeInt64 } from '../../core/encode'
import { asChainProxy } from '../../core/proxy'
import type { Json } from '../../core/types'
import { readParams } from '../../modules/_params/params_route'
import { wholeSecondsNs } from '../../modules/_values'
import { ActionReads } from '../../modules/ac/derived/u3_reads'
import { type EntryFacts, oClear, type Party, VALIDATE, validatorTable } from '../../modules/ac/derived/u3_tables'
import { DI_PARAMS_ENTITY } from '../../modules/di/params'
import { TD_PARAMS_ENTITY } from '../../modules/td/params'
import { participationKey } from '../../modules/td/participation'
import { genesisRateAt } from '../../modules/td/repay'
import { VERIFIABLE_SERVICE } from '../../modules/vs/entities'
import { readPointOf, stateReadsOf } from '../accreditation/actions'
import beneficiaries from '../accreditation/beneficiaries'
import { renderFeeGrants } from '../delegation/fee_grant_view'
import { getSponsorship } from '../delegation/sponsorship'
import { rowsOfDigest } from '../digest/view'
import { getPrice } from '../exchange-rate/price'
import {
  ApiError,
  atHeight,
  type Body,
  badRequest,
  defineRoute,
  notFound,
  type RouteCtx,
  responseTimeNs,
} from '../framework'
import { getGasPrice } from '../trust-deposit/epochs'
import {
  acceptsFee,
  and3,
  type CoinN,
  coinsOf,
  coinsOut,
  covers,
  decimalText,
  Findings,
  floorMul,
  NATIVE,
  nativePricing,
  networkFee,
  resolveFunding,
  type Settlement,
  scaledOf,
  settle,
  type Tri,
} from './check_calc'
import {
  type AccRow,
  accreditationsOf,
  type CorporationFacts,
  corporationOf,
  type SchemaFacts,
  schemaOf,
} from './check_facts'
import { CHECK_PARAMS, type CheckMsgType, checkMatrix, MSG_TYPE_URLS } from './check_params'
import { feeAllowancesOf, store } from './view'

type Obj = Record<string, unknown>

const ISSUANCE: CheckMsgType = 'MSG_TYPE_RECORD_CREDENTIAL_ISSUANCE'
const PRESENTATION: CheckMsgType = 'MSG_TYPE_RECORD_CREDENTIAL_PRESENTATION'
const VALIDATION: CheckMsgType = 'MSG_TYPE_VALIDATE_ONBOARDING'
const STORE: CheckMsgType = 'MSG_TYPE_STORE_DIGEST'
const REVOKE: CheckMsgType = 'MSG_TYPE_REVOKE_DIGEST'
const TRIGGER: CheckMsgType = 'MSG_TYPE_TRIGGER_RESOLVER'

const MAX_ID = BigInt(Number.MAX_SAFE_INTEGER)

// An id the store can hold, else null: no entry has a larger one
const idOf = (v: unknown): number | null => (typeof v === 'bigint' && v <= MAX_ID ? Number(v) : null)

const noRelease = async (): Promise<void> => undefined

// The same request with other parameters, for the readers that are routes; the snapshot stays open
const asking = (ctx: RouteCtx, params: Body): RouteCtx => ({ ...ctx, params, release: noRelease })

// The accounts of an entry as the node writes them
const sameAccount = (a: unknown, b: unknown): boolean => String(a).toLowerCase() === String(b).toLowerCase()

// What the node says, at the response block; null when it cannot say
class Node {
  private readonly proxy
  private readonly balances = new Map<string, Promise<bigint | null>>()

  constructor(private readonly ctx: RouteCtx) {
    this.proxy = asChainProxy(ctx.proxy)
  }

  get<T>(route: string): Promise<T | null> {
    if (!this.proxy) return Promise.resolve(null)
    return this.proxy.client.get<T>(route, this.ctx.height, { deadline: this.ctx.deadline })
  }

  // The spendable balance of an account in one denom
  balance(address: string, denom: string): Promise<bigint | null> {
    const key = `${address}|${denom}`
    let hit = this.balances.get(key)
    if (!hit) {
      hit = this.get<{ balance?: { amount?: unknown } }>(
        `/cosmos/bank/v1beta1/spendable_balances/${address}/by_denom?denom=${encodeURIComponent(denom)}`
      ).then((answer) => {
        const amount = answer?.balance?.amount
        return amount === undefined || amount === null || !/^\d+$/.test(String(amount)) ? null : BigInt(String(amount))
      })
      this.balances.set(key, hit)
    }
    return hit
  }

  // The spendable balance in each of the denoms; null when any is unknown
  async coins(address: string, denoms: string[]): Promise<CoinN[] | null> {
    const found = await Promise.all(denoms.map((d) => this.balance(address, d)))
    if (found.some((v) => v === null)) return null
    return denoms.map((denom, i) => ({ denom, amount: found[i] as bigint }))
  }
}

type BudgetState = { kind: 'unknown' } | { kind: 'none' } | { kind: 'budget'; budget: Obj }

async function budgetOf(node: Node, vsId: number): Promise<BudgetState> {
  const answer = await node.get<{ budget?: Obj | null }>(`/vs/v1/get?id=${vsId}`)
  if (answer === null) return { kind: 'unknown' }
  return answer.budget ? { kind: 'budget', budget: answer.budget } : { kind: 'none' }
}

interface Terms {
  vsAccount: string
  msgTypes: string[]
  feeSpendLimit: CoinN[]
  spendLimit: CoinN[]
}

const termsOf = (fields: Obj): Terms => ({
  vsAccount: String(fields.vs_account ?? ''),
  msgTypes: Array.isArray(fields.msg_types) ? (fields.msg_types as string[]) : [],
  feeSpendLimit: coinsOf(fields.fee_spend_limit) ?? [],
  spendLimit: coinsOf(fields.spend_limit) ?? [],
})

// The window of an entry is open at t
const windowOpen = (a: AccRow, t: bigint): boolean =>
  a.effectiveFrom !== null && a.effectiveFrom <= t && (a.effectiveUntil === null || a.effectiveUntil > t)

const denomsOf = (debit: CoinN[]): string[] => (debit.length === 0 ? [NATIVE] : debit.map((c) => c.denom))

const strings = (v: unknown): string[] => (Array.isArray(v) ? v.map(String) : [])

// The live Digest entry of a digest at the response block
async function liveDigest(ctx: RouteCtx, digest: string, timeNs: bigint) {
  const rows = await rowsOfDigest(ctx, digest)
  const row = rows.find((r) => r.fields.deleted !== true)
  if (!row) return null
  const expires = row.fields.expires
  if (expires !== null && expires !== undefined && BigInt(expires as bigint) <= timeNs) return null
  return row
}

// Get Price from a pricing asset to uvna at the response block; null when it finds no rate
async function toNative(ctx: RouteCtx, type: string, asset: unknown, amount: bigint): Promise<bigint | null> {
  try {
    const price = await getPrice(
      asking(ctx, {
        base_asset_type: type,
        base_asset: asset as string,
        quote_asset_type: 'COIN',
        quote_asset: NATIVE,
        amount,
      })
    )
    return BigInt(String(price.price))
  } catch (e) {
    if (e instanceof ApiError) return null
    throw e
  }
}

type VsVersion = NonNullable<Awaited<ReturnType<typeof store.get>>>

// What the parameters name: the entry, its owner, the schema and the entries of the message
interface Inputs {
  p: RouteCtx['params']
  type: CheckMsgType
  url: string
  isExchange: boolean
  verification: boolean
  vsId: number
  vsVersion: VsVersion
  own: Terms
  co: CorporationFacts
  schema: SchemaFacts | null
  named: Record<'issuer' | 'verifier' | 'vua' | 'context' | 'id', number | null>
  accs: Map<number, AccRow>
  applicant: AccRow | undefined
  applicantSchema: SchemaFacts | null
  validator: AccRow | undefined
}

// The request, with what the checks read and find on the way
interface Run extends Inputs {
  ctx: RouteCtx
  point: Awaited<ReturnType<typeof readPointOf>>
  t: bigint
  reads: ActionReads
  node: Node
  findings: Findings
  state: ActionReads['state']['flagsOf']
  tdParams: NonNullable<Awaited<ReturnType<typeof readParams>>>
  depositRate: bigint
  xrg: Awaited<ReturnType<typeof genesisRateAt>>
  applicantOwner: number | null
  coParty: Party | undefined
  ownerParty: Party | undefined
  // the terms the authorization checks read: the entry's own, or those of the digest's entry for Revoke
  terms: Terms
  settlement: Settlement | null
  // the creation fee of Store in uvna; null when unknown
  storeDebit: CoinN[] | null
  txRequired: boolean | null
}

// Reference: the entries and records the parameters name must exist and belong to `vs_id`
async function readReferences(ctx: RouteCtx): Promise<Inputs> {
  const p = ctx.params
  checkMatrix(p)
  const type = p.msg_type as CheckMsgType
  const vsId = idOf(p.vs_id)
  const vsVersion = vsId === null ? null : await store.get(ctx.db, VERIFIABLE_SERVICE, vsId, ctx.height)
  if (vsId === null || !vsVersion) throw notFound(`no verifiable service ${p.vs_id} at this block`)
  const co = await corporationOf(ctx, Number(vsVersion.fields.corporation_id))
  if (!co) throw notFound(`the owner of verifiable service ${vsId} is not indexed at this block`)

  const schemaId = p.schema_id === undefined ? null : idOf(p.schema_id)
  let schema: SchemaFacts | null = null
  if (p.schema_id !== undefined) {
    schema = schemaId === null ? null : await schemaOf(ctx, schemaId)
    if (!schema) throw notFound(`no credential schema ${p.schema_id} at this block`)
  }

  // the entries the parameters name, live or deleted
  const named = {
    issuer: p.issuer_accreditation_id === undefined ? null : idOf(p.issuer_accreditation_id),
    verifier: p.verifier_accreditation_id === undefined ? null : idOf(p.verifier_accreditation_id),
    vua: p.vua_issuer_accreditation_id === undefined ? null : idOf(p.vua_issuer_accreditation_id),
    context: p.accreditation_id === undefined ? null : idOf(p.accreditation_id),
    id: p.id === undefined ? null : idOf(p.id),
  }
  const accs = await accreditationsOf(
    ctx,
    Object.values(named).filter((v): v is number => v !== null)
  )
  const reference = (field: 'issuer' | 'verifier' | 'context', name: string): void => {
    const row = named[field] === null ? undefined : accs.get(named[field] as number)
    if (row && row.vsId !== vsId) throw badRequest(`the entry of ${name} belongs to another verifiable service`)
  }
  if (type === ISSUANCE) reference('issuer', 'issuer_accreditation_id')
  if (type === PRESENTATION) reference('verifier', 'verifier_accreditation_id')
  if (type === REVOKE) reference('context', 'accreditation_id')

  // Trigger, id form: the entry must be live
  if (type === TRIGGER && p.id !== undefined) {
    const entry = named.id === null ? undefined : accs.get(named.id)
    if (!entry || entry.deleted) throw notFound(`no live accreditation ${p.id} at this block`)
  }

  // Validation: the applicant entry and its validator entry
  const applicant = type === VALIDATION && named.id !== null ? accs.get(named.id) : undefined
  let applicantSchema: SchemaFacts | null = null
  let validator: AccRow | undefined
  if (type === VALIDATION) {
    if (!applicant || applicant.deleted) throw notFound(`no live accreditation ${p.id} at this block`)
    if (applicant.validatorId !== null) {
      validator = (await accreditationsOf(ctx, [applicant.validatorId])).get(applicant.validatorId)
      if (validator && validator.vsId !== vsId)
        throw badRequest('the validator entry of id belongs to another verifiable service')
    }
    applicantSchema = await schemaOf(ctx, applicant.schemaId)
  }

  return {
    p,
    type,
    url: MSG_TYPE_URLS[type],
    isExchange: type === ISSUANCE || type === PRESENTATION,
    verification: type === PRESENTATION,
    vsId,
    vsVersion,
    own: termsOf(vsVersion.fields),
    co,
    schema,
    named,
    accs,
    applicant,
    applicantSchema,
    validator,
  }
}

// Authorization of the corporation: GF-CHECK-1, GF-CHECK-3 and BAR-CHECK-1
async function corporationChecks(
  i: Inputs,
  reads: ActionReads,
  findings: Findings
): Promise<Pick<Run, 'applicantOwner' | 'coParty' | 'ownerParty'>> {
  const { co, applicant } = i
  findings.set('NGF_BLOCKED', (await reads.ngfOk([co.id])).get(co.id) !== true)
  const ecosystemId = i.schema?.ecosystemId ?? i.applicantSchema?.ecosystemId ?? null
  let applicantOwner: number | null = null
  if (applicant) applicantOwner = (await reads.owners([applicant.vsId])).get(applicant.vsId) ?? null
  let coParty: Party | undefined
  let ownerParty: Party | undefined
  if (ecosystemId !== null) {
    const controller = (await reads.controllersOf([ecosystemId])).get(ecosystemId) ?? null
    const ids = [co.id, ...(applicantOwner === null ? [] : [applicantOwner])]
    const parties = (await reads.partiesOf([{ ecosystemId, controller, corporationIds: ids }])).get(ecosystemId)
    coParty = parties?.get(co.id)
    ownerParty = applicantOwner === null ? undefined : parties?.get(applicantOwner)
    findings.set('EGF_REQUIRED', coParty === undefined || !coParty.gfOk)
    findings.set('BARRED_IN_ECOSYSTEM', coParty === undefined || !coParty.barOk)
  }
  return { applicantOwner, coParty, ownerParty }
}

async function openRun(ctx: RouteCtx, i: Inputs): Promise<Run> {
  const point = await readPointOf(ctx)
  const reads = new ActionReads(ctx.db, point, await stateReadsOf(ctx))
  const findings = new Findings()
  const corporation = await corporationChecks(i, reads, findings)
  const tdParams = await readParams(ctx, TD_PARAMS_ENTITY, [
    'trust_deposit_rate',
    'vua_reward_rate',
    'main_fiat_currency',
  ])
  if (!tdParams) throw notFound('no parameters at this block')
  return {
    ...i,
    ...corporation,
    ctx,
    point,
    t: wholeSecondsNs(point.timeNs),
    reads,
    node: new Node(ctx),
    findings,
    state: (ids) => reads.state.flagsOf(ids),
    tdParams,
    depositRate: scaledOf(tdParams.trust_deposit_rate),
    xrg: await genesisRateAt(ctx.db, ctx.height, point.timeNs),
    terms: i.own,
    settlement: null,
    storeDebit: null,
    txRequired: true,
  }
}

// What the exchange messages read about the account's entry and participation
async function exchangeFacts(run: Run, schema: SchemaFacts) {
  const { p, vsId, verification, named, accs, state, reads, co } = run
  const role = verification ? 'VERIFIER' : 'ISSUER'
  const entryId = verification ? named.verifier : named.issuer
  const flagIds = [entryId, named.vua, named.issuer].filter((v): v is number => v !== null)
  const ref = { vsId, schemaId: schema.id, role }
  return {
    schema,
    role,
    asked: verification ? p.verifier_accreditation_id : p.issuer_accreditation_id,
    entry: entryId === null ? undefined : accs.get(entryId),
    flags: await state(flagIds),
    ref,
    deposit: (await reads.depositsOf([ref])).get(participationKey(ref)) ?? null,
    trust: (await reads.trustDeposits([co.id])).get(co.id),
  }
}

type Exchange = Awaited<ReturnType<typeof exchangeFacts>>

// NO_ACCREDITATION, PARTICIPATION_BARRED and CORPORATION_BARRED: the payer's entry, or its service entry under an open mode
function accreditationChecks(run: Run, x: Exchange): void {
  const { findings, verification, t } = run
  const barred = (): void => {
    findings.set('PARTICIPATION_BARRED', x.deposit?.barred === true)
    findings.set('CORPORATION_BARRED', x.trust?.barred === true)
  }
  if (x.asked !== undefined) {
    const { entry } = x
    const valid = !!entry && !entry.deleted && entry.role === x.role && entry.schemaId === x.schema.id
    const s = entry ? x.flags.get(entry.id)?.accreditation_state : undefined
    const open = valid && windowOpen(entry as AccRow, t)
    findings.set('NO_ACCREDITATION', !(valid && (s === 'ACTIVE' || (s === 'BARRED' && open))))
    if (open) barred()
    return
  }
  const modes = verification
    ? ['VERIFIER_ONBOARDING_MODE_OPEN', 'VERIFIER_ONBOARDING_MODE_CREDENTIAL']
    : ['ISSUER_ONBOARDING_MODE_OPEN']
  findings.set('NO_ACCREDITATION', !modes.includes(verification ? x.schema.verifierMode : x.schema.issuerMode))
  barred()
}

// REFERENCE_MISMATCH and PRESENTATION_DIGEST_REQUIRED
async function referenceChecks(run: Run, x: Exchange): Promise<void> {
  const { p, vsId, verification, named, accs, state, reads, ctx, point, t, findings } = run
  const { schema } = x
  const listsActive = async (refs: { vsId: number; schemaId: number; role: string }[]): Promise<Tri[]> => {
    const deposits = await reads.depositsOf(refs)
    const ids = [...deposits.values()].flatMap((d) => d?.entryIds ?? [])
    const live = await state(ids)
    return refs.map((r) =>
      (deposits.get(participationKey(r))?.entryIds ?? []).some((id) => live.get(id)?.active === true)
    )
  }
  let mismatch = false
  if (x.asked === undefined) mismatch = (await listsActive([x.ref]))[0] === true
  if (verification) {
    if (p.issuer_accreditation_id !== undefined) {
      const e = named.issuer === null ? undefined : accs.get(named.issuer)
      if (
        !e ||
        e.deleted ||
        e.role !== 'ISSUER' ||
        e.schemaId !== schema.id ||
        e.effectiveFrom === null ||
        e.effectiveFrom > t
      )
        mismatch = true
    } else {
      const issuerVs = idOf(p.issuer_vs_id)
      const exists = issuerVs !== null && (await reads.owners([issuerVs])).has(issuerVs)
      if (!exists) mismatch = true
      else if ((await listsActive([{ vsId: issuerVs as number, schemaId: schema.id, role: 'ISSUER' }]))[0] === true)
        mismatch = true
    }
  } else if (schema.anchoring === 'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST' && p.credential_digest !== undefined) {
    const held = await liveDigest(ctx, p.credential_digest, point.timeNs)
    if (
      held &&
      (Number(held.fields.vs_id) !== vsId ||
        held.fields.schema_id === null ||
        Number(held.fields.schema_id) !== schema.id)
    )
      mismatch = true
  }
  const vua = named.vua === null ? undefined : accs.get(named.vua)
  if (p.vua_issuer_accreditation_id !== undefined) {
    if (!vua || vua.deleted || vua.role !== 'ISSUER' || vua.effectiveFrom === null || vua.effectiveFrom > t)
      mismatch = true
  }
  findings.set('REFERENCE_MISMATCH', mismatch)
  if (verification)
    findings.set('PRESENTATION_DIGEST_REQUIRED', schema.presentationValidity > 0n && p.anchored !== true)
}

// Fees and debit: the beneficiaries from the node and the amounts, NO_EXCHANGE_RATE and `transaction_required`
async function feeChecks(run: Run, x: Exchange): Promise<void> {
  const { p, verification, named, accs, ctx, findings, depositRate, xrg } = run
  const { schema } = x
  const issuerRow = named.issuer === null ? undefined : accs.get(named.issuer)
  const verifierRow = named.verifier === null ? undefined : accs.get(named.verifier)
  const discount = verification ? (verifierRow?.verificationDiscount ?? 0n) : (issuerRow?.issuanceDiscount ?? 0n)
  const query: Body = { schema_id: p.schema_id, verification }
  for (const name of ['issuer_accreditation_id', 'issuer_vs_id', 'verifier_accreditation_id', 'verifier_vs_id'])
    if (p[name] !== undefined) query[name] = p[name]
  let fees: bigint[] | null = null
  try {
    const answer = (await beneficiaries.handler(asking(ctx, query))) as { accreditations: Obj[] | null }
    if (answer.accreditations !== null)
      fees = answer.accreditations.map((e) => BigInt(String(verification ? e.verification_fees : e.issuance_fees)))
  } catch (e) {
    if (!(e instanceof ApiError)) throw e
  }

  const convert = (amount: bigint) => toNative(ctx, schema.pricing.type, schema.pricing.asset, amount)
  const globalRate = scaledOf(run.tdParams.vua_reward_rate)
  const vua = named.vua === null ? undefined : accs.get(named.vua)
  const vuaTerms = vua
    ? {
        rate: vua.vuaRate === null || vua.vuaRate > globalRate ? globalRate : vua.vuaRate,
        barred: x.flags.get(vua.id)?.barred === true,
      }
    : null
  if (fees !== null)
    run.settlement = await settle({ fees, discount, pricing: schema.pricing, depositRate, vua: vuaTerms, convert })
  const { settlement } = run

  if (settlement) {
    findings.set('NO_EXCHANGE_RATE', settlement.debit === null || (settlement.mints && xrg === null))
  } else {
    const pair = nativePricing(schema.pricing) ? true : (await convert(1n)) !== null
    findings.set('NO_EXCHANGE_RATE', !pair || xrg === null ? null : false)
  }

  const anchored =
    !verification &&
    (schema.anchoring === 'CREDENTIAL_ANCHORING_DIGEST' || schema.anchoring === 'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST')
  const needed = verification ? schema.presentationValidity > 0n || p.anchored === true : anchored
  run.txRequired = needed ? true : settlement ? settlement.trustFees > 0n : null
}

async function exchangeChecks(run: Run, schema: SchemaFacts): Promise<void> {
  const x = await exchangeFacts(run, schema)
  accreditationChecks(run, x)
  await referenceChecks(run, x)
  await feeChecks(run, x)
}

// Validation: the validator table of the applicant entry, and the trust units the escrow mints
async function validationChecks(run: Run, applicant: AccRow, applicantSchema: SchemaFacts): Promise<void> {
  const { findings, validator, state, reads, co, depositRate, xrg, applicantOwner } = run
  const flags = await state([applicant.id, ...(validator ? [validator.id] : [])])
  const paths = await reads.state.pathsOf([applicant.id])
  const ref = { vsId: applicant.vsId, schemaId: applicant.schemaId, role: applicant.role }
  const deposit = (await reads.depositsOf([ref])).get(participationKey(ref)) ?? null
  const trust = applicantOwner === null ? undefined : (await reads.trustDeposits([applicantOwner])).get(applicantOwner)
  const wLive = !!validator && !validator.deleted
  const facts: EntryFacts = {
    creationPath: paths.get(applicant.id) ?? 'ONBOARDING',
    deleted: false,
    state: flags.get(applicant.id)?.accreditation_state ?? 'PENDING',
    pending: applicant.pending,
    effectiveFromSet: applicant.effectiveFrom !== null,
    rootCondition: true,
    validatorLive: wLive,
    validatorActive: wLive && flags.get((validator as AccRow).id)?.active === true,
    participationDebt: deposit?.debt === true,
    participationTu: deposit?.tu === true,
    participationBarred: deposit?.barred === true,
    ownerNetworkDebt: trust?.debt === true,
    ownerBarred: trust?.barred === true,
    singlePending: true,
  }
  const self: Party = run.coParty ?? { id: co.id, ngfOk: true, gfOk: true, barOk: true }
  const owner: Party = run.ownerParty ?? { id: applicantOwner ?? -1, ngfOk: true, gfOk: true, barOk: true }
  const cell = validatorTable(facts, self, owner).get(VALIDATE)
  // the other codes do not depend on the cell
  findings.set('WRONG_STATE', !cell?.offered)
  findings.set('VALIDATOR_NOT_ACTIVE', !facts.validatorActive)
  findings.set('COUNTERPARTY_BARRED', !oClear(facts, owner))
  // the escrow mints trust units to both sides
  let validatorBound: bigint
  let applicantBound: bigint
  if (nativePricing(applicantSchema.pricing)) {
    validatorBound = floorMul(applicant.onboardingFees, depositRate)
    applicantBound = applicant.onboardingDeposit
  } else {
    validatorBound = applicant.onboardingDeposit / 2n
    applicantBound = applicant.onboardingDeposit - validatorBound
  }
  findings.set('NO_EXCHANGE_RATE', (validatorBound > 0n || applicantBound > 0n) && xrg === null)
}

// The creation fee of a digest stored directly, paid only by a message that creates an entry
async function storeChecks(run: Run): Promise<void> {
  const { ctx, p, point, findings, xrg } = run
  const params = await readParams(ctx, DI_PARAMS_ENTITY, ['digest_creation_fee'])
  if (!params) throw notFound('no parameters at this block')
  const fee = BigInt(String(params.digest_creation_fee))
  if (fee === 0n || (p.digest !== undefined && (await liveDigest(ctx, p.digest, point.timeNs)) !== null)) {
    run.storeDebit = []
    return
  }
  if (p.digest === undefined) {
    findings.set('NO_EXCHANGE_RATE', xrg === null ? null : false)
    return
  }
  const { main_fiat_currency: fiat } = run.tdParams
  const amount = await toNative(ctx, 'FIAT', fiat, fee)
  findings.set('NO_EXCHANGE_RATE', amount === null)
  if (amount !== null) run.storeDebit = amount > 0n ? [{ denom: NATIVE, amount }] : []
}

async function triggerChecks(run: Run): Promise<void> {
  const { ctx, reads, accs, named, vsId, findings } = run
  if (named.id !== null) findings.set('NO_ACCREDITATION', !(await triggerServes(ctx, reads, accs, named.id, vsId)))
}

async function revokeChecks(run: Run): Promise<void> {
  const { ctx, p, point, findings, named, accs, state, reads, co, own } = run
  const digest = await liveDigest(ctx, p.digest, point.timeNs)
  findings.set('DIGEST_NOT_FOUND', digest === null)
  if (p.accreditation_id !== undefined) {
    const row = named.context === null ? undefined : accs.get(named.context)
    let serves: boolean
    if (digest !== null)
      serves = named.context !== null && (await authoritySet(reads, digest.fields, ctx)).has(named.context)
    else serves = !!row && !row.deleted && (await state([row.id])).get(row.id)?.active === true
    findings.set('NO_ACCREDITATION', !serves)
  } else if (digest !== null) {
    const dVs = await store.get(ctx.db, VERIFIABLE_SERVICE, Number(digest.fields.vs_id), ctx.height)
    const belongs =
      !!dVs && Number(dVs.fields.corporation_id) === co.id && sameAccount(dVs.fields.vs_account, own.vsAccount)
    findings.set('REFERENCE_MISMATCH', !belongs)
    if (dVs) run.terms = termsOf(dVs.fields)
  }
}

// Authorization: the checks of the message, then AUTHZ-CHECK-3 steps 2 to 4 of the VS account
async function authorizationChecks(run: Run): Promise<void> {
  const { type, isExchange, schema, applicant, applicantSchema, findings } = run
  if (isExchange && schema) await exchangeChecks(run, schema)
  if (type === VALIDATION && applicant && applicantSchema) await validationChecks(run, applicant, applicantSchema)
  if (type === STORE) await storeChecks(run)
  if (type === TRIGGER) await triggerChecks(run)
  if (type === REVOKE) await revokeChecks(run)
  const { terms } = run
  findings.set(
    'VS_ACCOUNT_NOT_AUTHORIZED',
    terms.vsAccount === '' || terms.msgTypes.length === 0 || !terms.msgTypes.includes(type)
  )
}

type Payer = { kind: 'VS_ACCOUNT' | 'CORPORATION' | 'SPONSOR'; address: string; known: boolean }

// What the node and the sponsorship say: the budget, the fee allowance, the sponsor and the network fee
interface NodeFacts {
  budget: BudgetState
  allowance: Obj | null
  sponsorship: Obj | null
  sponsor: CorporationFacts | null
  sponsorOpen: boolean
  gasLimit: bigint | undefined
  gas: Obj | null
  fee: bigint | null
  now: bigint
}

async function readNodeFacts(run: Run): Promise<NodeFacts> {
  const { ctx, node, co, own, vsId, vsVersion } = run
  const gasLimit = run.p.gas_limit as bigint | undefined
  const sponsorId = co.sponsorId
  const [budget, allowance, sponsorship, sponsor] = await Promise.all([
    own.msgTypes.length > 0 ? budgetOf(node, vsId) : Promise.resolve<BudgetState>({ kind: 'none' }),
    own.vsAccount === ''
      ? Promise.resolve(null)
      : feeAllowancesOf(ctx, [vsVersion]).then((m) => m.get(`${co.id}/${own.vsAccount.toLowerCase()}`) ?? null),
    sponsorId === null ? Promise.resolve(null) : sponsorshipOf(ctx, sponsorId, co.id),
    sponsorId === null ? Promise.resolve(null) : corporationOf(ctx, sponsorId),
  ])
  let gas: Obj | null = null
  let fee: bigint | null = null
  if (gasLimit !== undefined) {
    gas = (await getGasPrice(ctx)) as Obj
    fee = networkFee(gasLimit, scaledOf(gas.network_gas_price_native))
  }
  return {
    budget,
    allowance,
    sponsorship,
    sponsor,
    sponsorOpen: sponsorship?.active === true && sponsor !== null,
    gasLimit,
    gas,
    fee,
    now: await responseTimeNs(ctx),
  }
}

// The fee payer: the VS account, or with `fee_granted` the corporation, or its sponsor when the sponsorship covers fees.
// A sponsor that cannot be judged leaves the corporation named and `known` false
async function feePayer(run: Run, nf: NodeFacts): Promise<Payer | null> {
  const { fee, sponsor, sponsorship, now } = nf
  const { co, own, ctx, node, url } = run
  if (fee === null) return null
  // no account signs when the VS account is the payer and it is empty
  if (run.p.fee_granted !== true)
    return own.vsAccount === '' ? null : { kind: 'VS_ACCOUNT', address: own.vsAccount, known: true }
  const payer: Payer = { kind: 'CORPORATION', address: co.policyAddress, known: true }
  if (nf.sponsorOpen && sponsorship?.covers_fees === true && sponsor) {
    const grant = await sponsorFeeGrant(ctx, sponsor.id, co.policyAddress)
    const balance = await node.balance(sponsor.policyAddress, NATIVE)
    const accepted = and3(
      grant?.allowance_present === true,
      strings(grant?.allowed_msg_type_urls).includes(url),
      grant === null ? false : acceptsFee(grant.allowance ?? null, fee, now),
      balance === null ? null : balance >= fee
    )
    if (accepted === true) return { kind: 'SPONSOR', address: sponsor.policyAddress, known: true }
    if (accepted === null) payer.known = false
  }
  return payer
}

// The fees an account pays when its funds are tried: one answer for each possible payer
function payerFee(fee: bigint | null, payer: Payer | null, kind: Payer['kind']): bigint[] {
  if (fee === null || payer === null) return [0n]
  if (!payer.known) return [0n, fee]
  return payer.kind === kind ? [fee] : [0n]
}

// FEE_ALLOWANCE_EXHAUSTED and GAS_LIMIT_EXCEEDED
function allowanceChecks(run: Run, nf: NodeFacts): void {
  if (run.p.fee_granted !== true) return
  const { findings, terms, url } = run
  const { allowance, fee, now, gasLimit, gas } = nf
  let exhausted: Tri = terms.feeSpendLimit.length === 0
  if (exhausted === false && fee !== null) {
    if (allowance === null || allowance.allowance_present !== true) exhausted = true
    else {
      const accepted = acceptsFee(allowance.allowance ?? null, fee, now)
      exhausted = accepted === null ? null : !accepted
    }
  }
  findings.set('FEE_ALLOWANCE_EXHAUSTED', exhausted)
  if (gasLimit !== undefined) {
    const cap = (Array.isArray(gas?.max_gas_per_msg_type) ? (gas?.max_gas_per_msg_type as Obj[]) : []).find(
      (e) => e.msg_type_url === url
    )
    findings.set('GAS_LIMIT_EXCEEDED', gasLimit > BigInt(String(cap?.max_gas ?? 0)))
  }
}

// FEE_PAYER_INSUFFICIENT_FUNDS and the payer's balance. An undecided payer is the corporation: the code stays
// unevaluated unless its balance covers the fee
async function payerFunds(run: Run, nf: NodeFacts, payer: Payer | null): Promise<bigint | null> {
  if (payer === null) return null
  const balance = await run.node.balance(payer.address, NATIVE)
  const short = balance === null ? null : balance < (nf.fee as bigint)
  run.findings.set('FEE_PAYER_INSUFFICIENT_FUNDS', payer.known ? short : short === false ? false : null)
  return balance
}

// BUDGET_EXCEEDED
function budgetCheck(run: Run, nf: NodeFacts, owed: CoinN[]): void {
  const { own, findings } = run
  const has = own.msgTypes.length > 0 && own.spendLimit.length > 0
  if (has && owed.length > 0) {
    if (nf.budget.kind === 'budget')
      findings.set('BUDGET_EXCEEDED', covers(coinsOf(nf.budget.budget.remaining_spend) ?? [], owed) === false)
    else findings.set('BUDGET_EXCEEDED', null)
  } else findings.set('BUDGET_EXCEEDED', false)
}

interface Funding {
  kind: 'SPONSOR' | 'CORPORATION'
  address: string
  corporation: number
  // what the exchange debits
  owed: CoinN[]
}

// INSUFFICIENT_FUNDS, and the account FUND-CHECK-1 resolves for a non-empty debit
async function fundingAccount(run: Run, nf: NodeFacts, payer: Payer | null, owed: CoinN[]): Promise<Funding> {
  const { co, node, type, findings } = run
  const { sponsor, sponsorship } = nf
  const corporation: Funding = { kind: 'CORPORATION', address: co.policyAddress, corporation: co.id, owed }
  if (owed.length === 0) {
    findings.set('INSUFFICIENT_FUNDS', false)
    return corporation
  }
  const denoms = denomsOf(owed)
  let sponsorSide: { applies: Tri; balance: CoinN[] | null; fees: bigint[] } | null = null
  if (nf.sponsorOpen && sponsorship && sponsor) {
    const msgOk = strings(sponsorship.msg_types).length === 0 || strings(sponsorship.msg_types).includes(type)
    const limit = coinsOf(sponsorship.spend_limit) ?? []
    const available = coinsOf(sponsorship.available_spend)
    const limitOk: Tri = limit.length === 0 ? true : available === null ? null : covers(available, owed)
    const applies = and3(msgOk, limitOk)
    sponsorSide = {
      applies,
      balance: applies === false ? null : await node.coins(sponsor.policyAddress, denoms),
      fees: payerFee(nf.fee, payer, 'SPONSOR'),
    }
  }
  const own = { balance: await node.coins(co.policyAddress, denoms), fees: payerFee(nf.fee, payer, 'CORPORATION') }
  const picked = resolveFunding(owed, { sponsor: sponsorSide, corporation: own })
  findings.set('INSUFFICIENT_FUNDS', picked.fails)
  if (picked.kind === 'SPONSOR' && sponsor) {
    return { kind: 'SPONSOR', address: sponsor.policyAddress, corporation: sponsor.id, owed }
  }
  return corporation
}

// The budget and the funds of the exchange or of Store; the other messages debit nothing
async function fundingChecks(run: Run, nf: NodeFacts, payer: Payer | null): Promise<Funding> {
  const { isExchange, type, settlement, findings, co } = run
  const debit = type === STORE ? run.storeDebit : (settlement?.debit ?? null)
  const corporation: Funding = { kind: 'CORPORATION', address: co.policyAddress, corporation: co.id, owed: debit ?? [] }
  if (!isExchange && type !== STORE) return corporation
  if (debit === null) {
    findings.set('BUDGET_EXCEEDED', null)
    findings.set('INSUFFICIENT_FUNDS', null)
    return corporation
  }
  budgetCheck(run, nf, debit)
  return fundingAccount(run, nf, payer, debit)
}

function responseBody(
  run: Run,
  nf: NodeFacts,
  payer: Payer | null,
  payerBalance: bigint | null,
  funding: Funding,
  fundingBalance: CoinN[] | null
): Body {
  const { findings, schema, settlement, isExchange } = run
  let feesBody: Body | null = null
  if (run.type === STORE) feesBody = { debit: run.storeDebit === null ? null : coinsOut(run.storeDebit) }
  if (isExchange && schema && settlement) {
    feesBody = {
      trust_fees: decimalText(settlement.trustFees),
      pricing_asset_type: schema.pricing.type,
      pricing_asset: schema.pricing.asset,
      debit: settlement.debit === null ? null : coinsOut(settlement.debit),
    }
  }
  const coin = (amount: bigint | null): Json => (amount === null ? null : { denom: NATIVE, amount: amount.toString() })
  return {
    allowed: findings.allowed(),
    reasons: findings.reasons(),
    unevaluated: findings.unevaluated(),
    transaction_required: run.txRequired,
    fees: feesBody as Json,
    network_fee: coin(nf.fee),
    funding_account: {
      address: funding.address,
      corporation_id: encodeInt64(funding.corporation),
      kind: funding.kind,
      spendable_balance: fundingBalance === null ? null : coinsOut(fundingBalance),
    },
    fee_payer:
      payer === null ? null : { address: payer.address, kind: payer.kind, spendable_balance: coin(payerBalance) },
    budget: nf.budget.kind === 'budget' ? (nf.budget.budget as Json) : null,
    fee_allowance: nf.allowance as Json,
  }
}

export async function check(ctx: RouteCtx): Promise<Body> {
  const run = await openRun(ctx, await readReferences(ctx))
  await authorizationChecks(run)
  const nf = await readNodeFacts(run)
  const payer = await feePayer(run, nf)
  allowanceChecks(run, nf)
  const payerBalance = await payerFunds(run, nf, payer)
  const funding = await fundingChecks(run, nf, payer)
  const fundingBalance = await run.node.coins(funding.address, denomsOf(funding.owed))
  return responseBody(run, nf, payer, payerBalance, funding, fundingBalance)
}

// The sponsorship of the pair at the response block; null when there is none
async function sponsorshipOf(ctx: RouteCtx, sponsor: number, sponsored: number): Promise<Obj | null> {
  try {
    const answer = await getSponsorship(
      asking(ctx, { sponsor_corporation_id: BigInt(sponsor), sponsored_corporation_id: BigInt(sponsored) })
    )
    return answer.sponsorship as Obj
  } catch (e) {
    if (e instanceof ApiError && e.status === 404) return null
    throw e
  }
}

// The SPONSORSHIP fee grant from the sponsor to the sponsored corporation's account, as List Fee Grants renders it
async function sponsorFeeGrant(ctx: RouteCtx, sponsor: number, grantee: string): Promise<Obj | null> {
  const rows = (await atHeight(ctx.db('fee_grant_v as v'), ctx.view, { alias: 'v', current: true })
    .where({
      'v.kind': 'SPONSORSHIP',
      'v.grantor_corporation_id': String(sponsor),
      'v.grantee': grantee,
      'v.deleted': false,
    })
    .select('v.*')) as Obj[]
  return rows.length === 0 ? null : ((await renderFeeGrants(ctx, rows))[0] as Obj)
}

// Trigger in the id form: the entry serves on Path 1 (its own) or on Path 3 (the first active entry of vs_id above it)
async function triggerServes(
  ctx: RouteCtx,
  reads: ActionReads,
  accs: Map<number, AccRow>,
  id: number,
  vsId: number
): Promise<boolean> {
  const entry = accs.get(id)
  if (!entry || entry.deleted) return false
  const active = async (e: AccRow): Promise<boolean> => (await reads.state.flagsOf([e.id])).get(e.id)?.active === true
  if (!(await active(entry))) return false
  if (entry.vsId === vsId) return true
  const seen = new Set([entry.id])
  let next = entry.validatorId
  while (next !== null && !seen.has(next)) {
    const above = (await accreditationsOf(ctx, [next])).get(next)
    if (!above || above.deleted) return false
    seen.add(above.id)
    if (above.vsId === vsId && (await active(above))) return true
    next = above.validatorId
  }
  return false
}

// [MOD-DI-MSG-2-2-1] authority_set: the validated entries of the issuer's participation and their active ancestors
async function authoritySet(reads: ActionReads, digest: Obj, ctx: RouteCtx): Promise<Set<number>> {
  if (digest.schema_id === null || digest.schema_id === undefined) return new Set()
  const ref = { vsId: Number(digest.vs_id), schemaId: Number(digest.schema_id), role: 'ISSUER' }
  const deposit = (await reads.depositsOf([ref])).get(participationKey(ref))
  if (!deposit) return new Set()
  const found = new Map<number, AccRow>()
  let level = [...(await accreditationsOf(ctx, deposit.entryIds)).values()].filter(
    (a) => !a.deleted && a.effectiveFrom !== null
  )
  while (level.length > 0) {
    for (const a of level) found.set(a.id, a)
    const up = level.map((a) => a.validatorId).filter((v): v is number => v !== null && !found.has(v))
    level = [...(await accreditationsOf(ctx, up)).values()].filter((a) => !a.deleted)
  }
  const flags = await reads.state.flagsOf([...found.keys()])
  return new Set([...found.keys()].filter((id) => flags.get(id)?.active === true))
}

export default defineRoute({
  path: '/v5/verifiable-service/check',
  response: 'CheckVsAccountMessageResponse',
  params: CHECK_PARAMS,
  handler: check,
})
