import {
  ACTION_MSG_TYPES,
  type ActionMsgType,
  type CreationPath,
  ELIGIBILITY_REASONS,
  type EligibilityReason,
  REASON_CODES,
  type ReasonCode,
  type UnavailableAction,
} from './u3_codes'

// The action tables of the spec as pure functions of the facts read at the response block. Nothing here reads a database.

const A = (name: string): ActionMsgType => `MSG_TYPE_${name}` as ActionMsgType
export const START = A('START_ONBOARDING')
export const RENEW = A('RENEW_ONBOARDING')
export const VALIDATE = A('VALIDATE_ONBOARDING')
export const WITHDRAW = A('WITHDRAW_ONBOARDING_REQUEST')
export const SET_UNTIL = A('SET_ACCREDITATION_EFFECTIVE_UNTIL')
export const REVOKE = A('REVOKE_ACCREDITATION')
export const SLASH = A('SLASH_PARTICIPATION_TRUST_DEPOSIT')
export const TRIGGER = A('TRIGGER_RESOLVER')
export const REPAY = A('REPAY_SLASH')
export const SET_EXCLUSION = A('SET_PARTICIPATION_EXCLUSION')

// A corporation acting on an entry, with its predicates at the response block. `gfOk` and `barOk` are the two halves of
// `eco_ok`; the controller is exempt from both.
export interface Party {
  id: number
  ngfOk: boolean
  gfOk: boolean
  barOk: boolean
}

export const ecoCodes = (p: Party): ReasonCode[] => [
  ...(p.gfOk ? [] : (['EGF_REQUIRED'] as const)),
  ...(p.barOk ? [] : (['BARRED_IN_ECOSYSTEM'] as const)),
]

// What the tables read about an entry E and its participation
export interface EntryFacts {
  creationPath: CreationPath
  deleted: boolean
  // `accreditation_state` of a live entry
  state: string
  // `onboarding_state` is PENDING
  pending: boolean
  effectiveFromSet: boolean
  // SELF_CREATED: the schema has a root entry whose window contains the later of T and `effective_from`, or starts after it
  rootCondition: boolean
  // W is live, and W is `active`
  validatorLive: boolean
  validatorActive: boolean
  // the live deposit of E's participation, none reads false
  participationDebt: boolean
  participationTu: boolean
  participationBarred: boolean
  // the owner's trust deposit
  ownerNetworkDebt: boolean
  ownerBarred: boolean
  singlePending: boolean
}

export interface Cell {
  offered: boolean
  // the failing conditions of an offered cell, in table order
  conditions: ReasonCode[]
}

export type Table = Map<ActionMsgType, Cell>

const orderReasons = (codes: Iterable<ReasonCode>): ReasonCode[] => {
  const set = new Set(codes)
  return REASON_CODES.filter((c) => set.has(c))
}

const orderActions = (actions: Iterable<ActionMsgType>): ActionMsgType[] => {
  const set = new Set(actions)
  return ACTION_MSG_TYPES.filter((a) => set.has(a))
}

const table = (names: ActionMsgType[]): Table => new Map(names.map((n) => [n, { offered: false, conditions: [] }]))

function offer(t: Table, action: ActionMsgType, conditions: ReasonCode[] = []): void {
  t.set(action, { offered: true, conditions: orderReasons(conditions) })
}

const WINDOW_STATES = ['ACTIVE', 'FUTURE', 'BARRED']

// Corporation-owner table. The cells of a deleted entry are empty: it has no entry action.
export function ownerTable(f: EntryFacts, owner: Party, validator: Party | null): Table {
  if (f.deleted) return new Map()
  const t = table([RENEW, WITHDRAW, SET_UNTIL, REVOKE])
  const s = f.state
  if (f.creationPath === 'ONBOARDING') {
    if (s === 'PENDING' && f.pending) offer(t, WITHDRAW)
    else if (f.pending && [...WINDOW_STATES, 'EXPIRED'].includes(s)) {
      offer(t, WITHDRAW)
      offer(t, REVOKE)
    } else if (!f.pending && s === 'ACTIVE') {
      const c: ReasonCode[] = []
      if (!f.validatorActive) c.push('VALIDATOR_NOT_ACTIVE')
      if (validator !== null && !validator.barOk) c.push('COUNTERPARTY_BARRED')
      if (!f.singlePending) c.push('ONBOARDING_PENDING')
      c.push(...ecoCodes(owner))
      offer(t, RENEW, c)
      offer(t, REVOKE)
    } else if (!f.pending && (s === 'FUTURE' || s === 'BARRED')) offer(t, REVOKE)
  } else if (!f.pending && WINDOW_STATES.includes(s)) {
    if (f.creationPath === 'SELF_CREATED' && !f.rootCondition) {
      // the cell stays empty: WRONG_STATE
    } else offer(t, SET_UNTIL, ecoCodes(owner))
    offer(t, REVOKE)
  }
  return t
}

// Neither the participation of E nor its owner is barred, and bar_ok(owner)
export const oClear = (f: Pick<EntryFacts, 'participationBarred' | 'ownerBarred'>, owner: Party): boolean =>
  !(f.participationBarred || f.ownerBarred || !owner.barOk)

// Validator table; empty when E is deleted or has no live validator
export function validatorTable(f: EntryFacts, validator: Party | null, owner: Party): Table {
  if (f.deleted || validator === null) return new Map()
  const t = table([VALIDATE, SET_UNTIL, REVOKE, SLASH])
  if (f.creationPath === 'ROOT') return t
  const s = f.state
  const inactive: ReasonCode[] = f.validatorActive ? [] : ['VALIDATOR_NOT_ACTIVE']
  const validate = (): ReasonCode[] => [
    ...inactive,
    ...(oClear(f, owner) ? [] : (['COUNTERPARTY_BARRED'] as const)),
    ...ecoCodes(validator),
  ]
  const plain = (): ReasonCode[] => [...inactive, ...ecoCodes(validator)]
  const slash = (): ReasonCode[] => [
    ...inactive,
    ...(validator.barOk ? [] : (['BARRED_IN_ECOSYSTEM'] as const)),
    ...(f.participationTu ? [] : (['NO_TRUST_UNITS'] as const)),
    ...(f.ownerNetworkDebt ? (['OWNER_NETWORK_DEBT'] as const) : []),
  ]
  if (f.creationPath === 'ONBOARDING') {
    if (s === 'PENDING' && f.pending) offer(t, VALIDATE, validate())
    else if (f.pending && [...WINDOW_STATES, 'EXPIRED'].includes(s)) {
      // a renewal whose window has ended is neither validated nor given a new end
      if (s !== 'EXPIRED') {
        offer(t, VALIDATE, validate())
        offer(t, SET_UNTIL, plain())
      }
      offer(t, REVOKE, plain())
      offer(t, SLASH, slash())
    } else if (!f.pending && WINDOW_STATES.includes(s)) {
      offer(t, SET_UNTIL, plain())
      offer(t, REVOKE, plain())
      offer(t, SLASH, slash())
    }
  } else if (f.creationPath === 'SELF_CREATED' && !f.pending && WINDOW_STATES.includes(s)) {
    offer(t, REVOKE, plain())
    offer(t, SLASH, slash())
  }
  return t
}

// Controller actions: those of the participation only, once E is deleted
export function controllerTable(f: EntryFacts): Table {
  const t = table(f.deleted ? [SLASH, SET_EXCLUSION] : [REVOKE, SLASH, SET_EXCLUSION])
  if (!f.deleted && f.effectiveFromSet) offer(t, REVOKE)
  offer(t, SLASH, participationSlashConditions(f))
  offer(t, SET_EXCLUSION)
  return t
}

const participationSlashConditions = (f: Pick<EntryFacts, 'participationTu' | 'ownerNetworkDebt'>): ReasonCode[] => [
  ...(f.participationTu ? [] : (['NO_TRUST_UNITS'] as const)),
  ...(f.ownerNetworkDebt ? (['OWNER_NETWORK_DEBT'] as const) : []),
]

// Ancestor table of a corporation X owning an active entry above E; E is live
export function ancestorTable(f: EntryFacts, x: Party): Table {
  const t = table([REVOKE, SLASH, TRIGGER])
  if (f.effectiveFromSet) {
    offer(t, REVOKE, ecoCodes(x))
    offer(t, SLASH, [...(x.barOk ? [] : (['BARRED_IN_ECOSYSTEM'] as const)), ...participationSlashConditions(f)])
  }
  if (f.state === 'ACTIVE') offer(t, TRIGGER)
  return t
}

// The actions of a table that its party may execute: offered, no failing condition, and `ngf_ok`
export function availableOf(t: Table, party: Party, extra: ActionMsgType[] = []): ActionMsgType[] {
  if (!party.ngfOk) return []
  const out = [...t.entries()].filter(([, c]) => c.offered && c.conditions.length === 0).map(([a]) => a)
  return orderActions([...out, ...extra])
}

// What one corporation X holds against E: the tables of its relations, and the actions it gets on top of them
export interface Relation {
  table: Table
  extra?: ActionMsgType[]
}

// `available_actions` and `unavailable_actions` of X over its relations. For each relation that lists an action the code
// is WRONG_STATE when the cell is empty, else its failing conditions with NGF_BLOCKED first when `ngf_ok(X)` fails.
export function actionsFor(
  x: Party,
  relations: Relation[]
): { available: ActionMsgType[]; unavailable: UnavailableAction[] } {
  const available = new Set<ActionMsgType>()
  const codes = new Map<ActionMsgType, Set<ReasonCode>>()
  for (const r of relations) {
    for (const a of availableOf(r.table, x, r.extra)) available.add(a)
    for (const [action, cell] of r.table) {
      const set = codes.get(action) ?? new Set<ReasonCode>()
      if (!cell.offered) set.add('WRONG_STATE')
      else {
        if (!x.ngfOk) set.add('NGF_BLOCKED')
        for (const c of cell.conditions) set.add(c)
      }
      codes.set(action, set)
    }
  }
  const unavailable = orderActions(codes.keys())
    .filter((a) => !available.has(a))
    .map((a) => ({ msg_type: a, reasons: orderReasons(codes.get(a) as Set<ReasonCode>) }))
  return { available: orderActions(available), unavailable }
}

// What the participation tables read: the live deposit of P at the response block
export interface ParticipationFacts {
  debt: boolean
  tu: boolean
  ownerNetworkDebt: boolean
}

// TD-QRY-4 and TD-QRY-5: REPAY_SLASH for O, SLASH and SET_PARTICIPATION_EXCLUSION for C
export function participationTables(f: ParticipationFacts): { owner: Table; controller: Table } {
  const owner = table([REPAY])
  if (f.debt) offer(owner, REPAY)
  const controller = table([SLASH, SET_EXCLUSION])
  offer(
    controller,
    SLASH,
    participationSlashConditions({ participationTu: f.tu, ownerNetworkDebt: f.ownerNetworkDebt })
  )
  offer(controller, SET_EXCLUSION)
  return { owner, controller }
}

// What the eligibility table reads about an applicant A, the participation P and the validator entry W'
export interface EligibilityFacts {
  applicant: Party
  corporationBarred: boolean
  participationBarred: boolean
  validatorActive: boolean
  validatorCorporationBarOk: boolean
  // live entries of P that name W' as validator
  underPending: boolean
  underNeverEnding: boolean
  underCount: number
  liveCount: number
  maxEntries: number
}

export function eligibilityOf(f: EligibilityFacts): { eligible: boolean; reasons: EligibilityReason[] } {
  const fail = new Set<EligibilityReason>()
  if (!f.applicant.ngfOk) fail.add('NGF_BLOCKED')
  if (!f.applicant.gfOk) fail.add('EGF_REQUIRED')
  if (!f.applicant.barOk) fail.add('BARRED_IN_ECOSYSTEM')
  if (f.corporationBarred) fail.add('CORPORATION_BARRED')
  if (f.participationBarred) fail.add('PARTICIPATION_BARRED')
  if (!f.validatorActive) fail.add('VALIDATOR_NOT_ACTIVE')
  if (!f.validatorCorporationBarOk) fail.add('COUNTERPARTY_BARRED')
  if (f.underPending) fail.add('ONBOARDING_PENDING')
  if (f.underNeverEnding) fail.add('SUCCESSOR_BLOCKED')
  if (f.underCount >= 2 || f.liveCount >= f.maxEntries) fail.add('ENTRY_LIMIT')
  const reasons = ELIGIBILITY_REASONS.filter((r) => fail.has(r))
  return { eligible: reasons.length === 0, reasons }
}
