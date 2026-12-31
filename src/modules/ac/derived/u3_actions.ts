import type { Db } from '../../../core/types'
import { wholeSecondsNs } from '../../_values'
import { type ParticipationRef, participationKey } from '../../td/participation'
import type { ReadPoint, StateReads } from './u1_state'
import { type ActionMsgType, type CreationPath, type EligibilityReason, type UnavailableAction } from './u3_codes'
import { ActionReads, type EntryRow, type SchemaRow } from './u3_reads'
import {
  actionsFor,
  ancestorTable,
  availableOf,
  controllerTable,
  type EntryFacts,
  eligibilityOf,
  ownerTable,
  type Party,
  participationTables,
  REPAY,
  type Relation,
  validatorTable,
} from './u3_tables'

export * from './u3_codes'

// Display hints computed at the response block from the versioned rows; the node stays the authority.

const MAX_STORED_ID = BigInt(Number.MAX_SAFE_INTEGER)

// The `for_corporation_id` of a request: a uint64, or none. An id no corporation can have names no corporation.
export type ForCorporation = bigint | number | null | undefined

const corporationOf = (value: ForCorporation): number | null | 'none' => {
  if (value === null || value === undefined) return null
  const big = BigInt(value)
  return big > MAX_STORED_ID ? 'none' : Number(big)
}

export interface EntryActionFields {
  creation_path: CreationPath
  corporation_available_actions: ActionMsgType[]
  validator_available_actions: ActionMsgType[]
  controller_available_actions: ActionMsgType[]
  // with `for_corporation_id` only
  available_actions?: ActionMsgType[]
  unavailable_actions?: UnavailableAction[]
}

interface Walk {
  entry: EntryRow
  next: number | null
  // the live entries passed over above the validator, nearest first, validator included when it is live
  chain: EntryRow[]
  visited: Set<number>
}

// The walk above a set of entries, one read per level of the tree
async function walkAbove(reads: ActionReads, entries: EntryRow[], full: boolean): Promise<Walk[]> {
  const walks: Walk[] = entries
    .filter((e) => !e.deleted)
    .map((entry) => ({ entry, next: entry.validatorId, chain: [], visited: new Set([entry.id]) }))
  let open = walks.filter((w) => w.next !== null)
  while (open.length > 0) {
    const rows = await reads.entries(open.map((w) => w.next as number))
    const still: Walk[] = []
    for (const w of open) {
      const row = rows.get(w.next as number)
      if (!row || row.deleted || w.visited.has(row.id)) continue
      w.chain.push(row)
      w.visited.add(row.id)
      if (full && row.validatorId !== null) {
        w.next = row.validatorId
        still.push(w)
      }
    }
    open = still
  }
  return walks
}

// Does a root entry of the schema hold the window of a self-created entry (node `governingRoot`)
function rootCondition(
  entry: EntryRow,
  schema: SchemaRow | undefined,
  roots: Map<number, EntryRow>,
  t: bigint
): boolean {
  const from = entry.effectiveFrom ?? t
  const at = from > t ? from : t
  return (schema?.rootIds ?? []).some((id) => {
    const r = roots.get(id)
    if (!r || r.effectiveFrom === null) return false
    const inWindow = r.effectiveFrom <= at && (r.effectiveUntil === null || r.effectiveUntil > at)
    return inWindow || r.effectiveFrom > at
  })
}

// The action fields of entries at the block: the three arrays and the creation path always, `available_actions` and
// `unavailable_actions` for `forCorporation`. An id with no entry at the block is absent from the result.
export async function entryActionFieldsAt(
  db: Db,
  ids: number[],
  point: ReadPoint,
  forCorporation?: ForCorporation,
  state?: StateReads
): Promise<Map<number, EntryActionFields>> {
  const out = new Map<number, EntryActionFields>()
  const reads = new ActionReads(db, point, state)
  const entries = [...(await reads.entries(ids)).values()]
  if (entries.length === 0) return out
  const wanted = corporationOf(forCorporation)
  const x = wanted === null || wanted === 'none' ? null : wanted
  const walks = await walkAbove(reads, entries, x !== null)
  const xExists = x !== null && (await reads.corporationExists(x))

  // the live entries whose state is read: E, W and the ancestors
  const chainRows = new Map<number, EntryRow>()
  for (const w of walks) for (const r of w.chain) chainRows.set(r.id, r)
  const states = await reads.liveStates([...entries, ...chainRows.values()])

  const owners = await reads.owners([...entries, ...chainRows.values()].map((e) => e.vsId))
  const schemas = await reads.schemas(entries.map((e) => e.schemaId))
  const controllers = await reads.controllersOf([...new Set([...schemas.values()].map((s) => s.ecosystemId))])
  const paths = await reads.state.pathsOf(entries.map((e) => e.id))

  const refs: ParticipationRef[] = entries.map((e) => ({ vsId: e.vsId, schemaId: e.schemaId, role: e.role }))
  const deposits = await reads.depositsOf(refs)
  const ownerIds = entries.map((e) => owners.get(e.vsId)).filter((id): id is number => id !== undefined)
  const trust = await reads.trustDeposits(ownerIds)

  const t = wholeSecondsNs(point.timeNs)
  const listed = new Set<number>()
  const rootIds = new Set<number>()
  for (const e of entries) {
    for (const id of deposits.get(participationKey({ vsId: e.vsId, schemaId: e.schemaId, role: e.role }))?.entryIds ??
      [])
      listed.add(id)
    for (const id of schemas.get(e.schemaId)?.rootIds ?? []) rootIds.add(id)
  }
  const around = await reads.entries([...listed, ...rootIds])

  // the parties of each ecosystem: owners, validators, controller, and X
  const corporationsOf = new Map<number, Set<number>>()
  const walkOf = new Map(walks.map((w) => [w.entry.id, w]))
  for (const e of entries) {
    const eco = schemas.get(e.schemaId)?.ecosystemId
    if (eco === undefined) continue
    const set = corporationsOf.get(eco) ?? new Set<number>()
    const owner = owners.get(e.vsId)
    if (owner !== undefined) set.add(owner)
    const w = walkOf.get(e.id)?.chain[0]
    const validator = w ? owners.get(w.vsId) : undefined
    if (validator !== undefined) set.add(validator)
    const controller = controllers.get(eco)
    if (controller !== undefined) set.add(controller)
    if (x !== null && xExists) set.add(x)
    corporationsOf.set(eco, set)
  }
  const parties = await reads.partiesOf(
    [...corporationsOf].map(([ecosystemId, set]) => ({
      ecosystemId,
      controller: controllers.get(ecosystemId) ?? null,
      corporationIds: [...set],
    }))
  )

  for (const e of entries) {
    const schema = schemas.get(e.schemaId)
    const eco = schema?.ecosystemId
    const path = paths.get(e.id) as CreationPath
    const ownerId = owners.get(e.vsId)
    const deposit = deposits.get(participationKey({ vsId: e.vsId, schemaId: e.schemaId, role: e.role })) ?? null
    const oTrust = ownerId === undefined ? undefined : trust.get(ownerId)
    const here = eco === undefined ? undefined : parties.get(eco)
    const owner = ownerId === undefined ? undefined : here?.get(ownerId)
    const walk = walkOf.get(e.id)
    const w = walk?.chain[0]
    const validator = w
      ? owners.get(w.vsId) !== undefined
        ? here?.get(owners.get(w.vsId) as number)
        : undefined
      : undefined
    const controllerId = eco === undefined ? undefined : controllers.get(eco)
    const controller = controllerId === undefined ? undefined : here?.get(controllerId)
    if (!owner || !controller) {
      out.set(e.id, {
        creation_path: path,
        corporation_available_actions: [],
        validator_available_actions: [],
        controller_available_actions: [],
        ...(x !== null || wanted === 'none' ? { available_actions: [], unavailable_actions: [] } : {}),
      })
      continue
    }
    const state = e.deleted ? (e.endReason ?? '') : (states.get(e.id) ?? 'PENDING')
    const wActive = w !== undefined && states.get(w.id) === 'ACTIVE'
    // single_pending: no other entry listed by the participation shares the validator and is PENDING
    let singlePending = true
    if (!e.deleted && path === 'ONBOARDING' && !e.pending && state === 'ACTIVE') {
      for (const id of deposit?.entryIds ?? []) {
        const o = around.get(id)
        if (o && id !== e.id && !o.deleted && o.validatorId === e.validatorId && o.pending) singlePending = false
      }
    }
    const facts: EntryFacts = {
      creationPath: path,
      deleted: e.deleted,
      state,
      pending: e.pending,
      effectiveFromSet: e.effectiveFrom !== null,
      rootCondition: path === 'SELF_CREATED' && !e.deleted ? rootCondition(e, schema, around, t) : true,
      validatorLive: w !== undefined,
      validatorActive: wActive,
      participationDebt: deposit?.debt === true,
      participationTu: deposit?.tu === true,
      participationBarred: deposit?.barred === true,
      ownerNetworkDebt: oTrust?.debt === true,
      ownerBarred: oTrust?.barred === true,
      singlePending,
    }
    const ownerT = ownerTable(facts, owner, validator ?? null)
    const validatorT = validatorTable(facts, validator ?? null, owner)
    const controllerT = controllerTable(facts)
    const repay = facts.participationDebt ? [REPAY] : []
    const fields: EntryActionFields = {
      creation_path: path,
      corporation_available_actions: availableOf(ownerT, owner, repay),
      validator_available_actions: validator ? availableOf(validatorT, validator) : [],
      controller_available_actions: availableOf(controllerT, controller),
    }
    if (wanted === 'none' || (x !== null && !xExists)) {
      fields.available_actions = []
      fields.unavailable_actions = []
    } else if (x !== null) {
      const party = here?.get(x)
      const relations: Relation[] = []
      if (party) {
        if (x === owner.id) relations.push({ table: ownerT, extra: repay })
        if (validator && x === validator.id) relations.push({ table: validatorT })
        if (x === controller.id) relations.push({ table: controllerT })
        if (!e.deleted && walk?.chain.some((a) => states.get(a.id) === 'ACTIVE' && owners.get(a.vsId) === x))
          relations.push({ table: ancestorTable(facts, party) })
        const result = actionsFor(party, relations)
        fields.available_actions = result.available
        fields.unavailable_actions = result.unavailable
      } else {
        fields.available_actions = []
        fields.unavailable_actions = []
      }
    }
    out.set(e.id, fields)
  }
  return out
}

export interface ParticipationActionFields {
  available_actions: ActionMsgType[]
  unavailable_actions: UnavailableAction[]
}

// `available_actions` and `unavailable_actions` of participation deposits for a corporation: the live deposit of each
// participation at the block, whichever row the caller returns
export async function participationActionFieldsAt(
  db: Db,
  refs: ParticipationRef[],
  point: ReadPoint,
  forCorporation: bigint | number
): Promise<Map<string, ParticipationActionFields>> {
  const out = new Map<string, ParticipationActionFields>()
  const wanted = corporationOf(forCorporation)
  const reads = new ActionReads(db, point)
  const x = wanted === null || wanted === 'none' ? null : wanted
  const exists = x !== null && (await reads.corporationExists(x))
  if (!exists) {
    for (const r of refs) out.set(participationKey(r), { available_actions: [], unavailable_actions: [] })
    return out
  }
  const owners = await reads.owners(refs.map((r) => r.vsId))
  const schemas = await reads.schemas(refs.map((r) => r.schemaId))
  const controllers = await reads.controllersOf([...new Set([...schemas.values()].map((s) => s.ecosystemId))])
  const deposits = await reads.depositsOf(refs)
  const trust = await reads.trustDeposits([...owners.values()])
  const ngf = await reads.ngfOk([x])
  const party: Party = { id: x, ngfOk: ngf.get(x) === true, gfOk: true, barOk: true }
  for (const r of refs) {
    const ownerId = owners.get(r.vsId)
    const eco = schemas.get(r.schemaId)?.ecosystemId
    const controller = eco === undefined ? undefined : controllers.get(eco)
    const deposit = deposits.get(participationKey(r)) ?? null
    const tables = participationTables({
      debt: deposit?.debt === true,
      tu: deposit?.tu === true,
      ownerNetworkDebt: ownerId !== undefined && trust.get(ownerId)?.debt === true,
    })
    const relations: Relation[] = []
    if (ownerId === x) relations.push({ table: tables.owner })
    if (controller === x) relations.push({ table: tables.controller })
    const result = actionsFor(party, relations)
    out.set(participationKey(r), { available_actions: result.available, unavailable_actions: result.unavailable })
  }
  return out
}

export interface OnboardingEligibility {
  eligible: boolean
  reasons: EligibilityReason[]
}

// The validator role MOD-AC-MSG-1-2-2 requires for an applicant role under the schema's modes (node `validatorRole`)
export function validatorRoleFor(applicantRole: string, schema: SchemaRow): string | null {
  const issuer = schema.issuerMode
  const verifier = schema.verifierMode
  switch (applicantRole) {
    case 'ISSUER':
      if (issuer === 'ISSUER_ONBOARDING_MODE_GRANTOR_ONBOARDING_PROCESS') return 'ISSUER_GRANTOR'
      if (issuer === 'ISSUER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS') return 'ECOSYSTEM'
      return null
    case 'ISSUER_GRANTOR':
      return issuer === 'ISSUER_ONBOARDING_MODE_GRANTOR_ONBOARDING_PROCESS' ? 'ECOSYSTEM' : null
    case 'VERIFIER':
      if (verifier === 'VERIFIER_ONBOARDING_MODE_GRANTOR_ONBOARDING_PROCESS') return 'VERIFIER_GRANTOR'
      if (verifier === 'VERIFIER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS') return 'ECOSYSTEM'
      return null
    case 'VERIFIER_GRANTOR':
      return verifier === 'VERIFIER_ONBOARDING_MODE_GRANTOR_ONBOARDING_PROCESS' ? 'ECOSYSTEM' : null
    case 'HOLDER':
      return schema.holderMode === 'HOLDER_ONBOARDING_MODE_ISSUER_ONBOARDING_PROCESS' ? 'ISSUER' : null
    default:
      return null
  }
}

// The owner of the applicant's service entry at the block; null when the entry does not exist then
export async function applicantCorporationAt(db: Db, applicantVsId: number, point: ReadPoint): Promise<number | null> {
  return (await new ActionReads(db, point).owners([applicantVsId])).get(applicantVsId) ?? null
}

// `onboarding_eligibility` of entries W' for an applicant (vs, role): an object for an entry whose role is the validator role
// the applicant's role needs under its schema, null for any other
export async function onboardingEligibilityAt(
  db: Db,
  ids: number[],
  applicant: { vsId: number; role: string },
  point: ReadPoint,
  state?: StateReads
): Promise<Map<number, OnboardingEligibility | null>> {
  const out = new Map<number, OnboardingEligibility | null>()
  const reads = new ActionReads(db, point, state)
  const entries = [...(await reads.entries(ids)).values()]
  if (entries.length === 0) return out
  const schemas = await reads.schemas(entries.map((e) => e.schemaId))
  const asks = entries.filter((e) => {
    const s = schemas.get(e.schemaId)
    return s !== undefined && validatorRoleFor(applicant.role, s) === e.role
  })
  for (const e of entries) if (!asks.includes(e)) out.set(e.id, null)
  if (asks.length === 0) return out
  const owners = await reads.owners([applicant.vsId, ...asks.map((e) => e.vsId)])
  const a = owners.get(applicant.vsId)
  const controllers = await reads.controllersOf([
    ...new Set(asks.map((e) => schemas.get(e.schemaId)?.ecosystemId as number)),
  ])
  const states = await reads.liveStates(asks)
  const maxEntries = await reads.maxEntriesPerParticipation()
  const refs = asks.map((e) => ({ vsId: applicant.vsId, schemaId: e.schemaId, role: applicant.role }))
  const deposits = await reads.depositsOf(refs)
  const trust = a === undefined ? new Map() : await reads.trustDeposits([a])
  const listed = [...deposits.values()].flatMap((d) => d?.entryIds ?? [])
  const mine = await reads.entries(listed)
  const ecosystems = [...new Set(asks.map((e) => schemas.get(e.schemaId)?.ecosystemId as number))]
  const parties = await reads.partiesOf(
    ecosystems.map((ecosystemId) => ({
      ecosystemId,
      controller: controllers.get(ecosystemId) ?? null,
      corporationIds: [
        a,
        ...asks.filter((x) => schemas.get(x.schemaId)?.ecosystemId === ecosystemId).map((x) => owners.get(x.vsId)),
      ].filter((id): id is number => id !== undefined),
    }))
  )
  for (const e of asks) {
    const eco = schemas.get(e.schemaId)?.ecosystemId as number
    const here = parties.get(eco)
    const applicantParty = a === undefined ? undefined : here?.get(a)
    const validatorCorporation = owners.get(e.vsId)
    const validatorParty = validatorCorporation === undefined ? undefined : here?.get(validatorCorporation)
    if (!applicantParty) {
      out.set(e.id, null)
      continue
    }
    const deposit =
      deposits.get(participationKey({ vsId: applicant.vsId, schemaId: e.schemaId, role: applicant.role })) ?? null
    const live = (deposit?.entryIds ?? [])
      .map((id) => mine.get(id))
      .filter((r): r is EntryRow => r !== undefined && !r.deleted)
    const under = live.filter((r) => r.validatorId === e.id)
    const t = a === undefined ? undefined : trust.get(a)
    out.set(
      e.id,
      eligibilityOf({
        applicant: applicantParty,
        corporationBarred: t?.barred === true,
        participationBarred: deposit?.barred === true,
        validatorActive: !e.deleted && states.get(e.id) === 'ACTIVE',
        validatorCorporationBarOk: validatorParty?.barOk ?? true,
        underPending: under.some((r) => r.pending),
        underNeverEnding: under.some((r) => !r.pending && r.effectiveUntil === null),
        underCount: under.length,
        liveCount: live.length,
        maxEntries,
      })
    )
  }
  return out
}
