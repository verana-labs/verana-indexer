// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The derived state of M5b by the rules of the spec, computed from the recording model: accreditation state and flags,
// the counters, the children, the actions and the eligibility. Every function is a brute-force reading of the rules at
// one block; nothing here mirrors how an implementation would keep the values.
import { World as GfWorld, ngfInForce } from '../m3b/_model'
import { type AcRow, type AcState, key3, type Ledger, type PtdRow, type World } from './_model'
import { D18, decOut, parseNs } from './_recording'

export type State =
  | 'PENDING'
  | 'FUTURE'
  | 'ACTIVE'
  | 'BARRED'
  | 'EXPIRED'
  | 'REVOKED'
  | 'SLASHED'
  | 'WITHDRAWN'
  | 'GENESIS_REMOVED'

export const LIVE_STATES: State[] = ['PENDING', 'FUTURE', 'ACTIVE', 'BARRED', 'EXPIRED']
export const DELETED_STATES: State[] = ['REVOKED', 'SLASHED', 'WITHDRAWN', 'GENESIS_REMOVED']

export const ROLE_FIELD: Record<string, string> = {
  ECOSYSTEM: 'ecosystem',
  ISSUER_GRANTOR: 'issuer_grantor',
  ISSUER: 'issuer',
  VERIFIER_GRANTOR: 'verifier_grantor',
  VERIFIER: 'verifier',
  HOLDER: 'holder',
}
export const ROLE_ORDER = ['ECOSYSTEM', 'ISSUER_GRANTOR', 'ISSUER', 'VERIFIER_GRANTOR', 'VERIFIER', 'HOLDER']
export const CHILD_ROLES = ['ISSUER_GRANTOR', 'ISSUER', 'VERIFIER_GRANTOR', 'VERIFIER', 'HOLDER']

// MsgType names with their numbers: the order of every action array
export const MSG: Record<string, number> = {
  MSG_TYPE_RENEW_ONBOARDING: 11,
  MSG_TYPE_VALIDATE_ONBOARDING: 12,
  MSG_TYPE_WITHDRAW_ONBOARDING_REQUEST: 13,
  MSG_TYPE_SET_ACCREDITATION_EFFECTIVE_UNTIL: 15,
  MSG_TYPE_REVOKE_ACCREDITATION: 16,
  MSG_TYPE_SLASH_PARTICIPATION_TRUST_DEPOSIT: 18,
  MSG_TYPE_TRIGGER_RESOLVER: 20,
  MSG_TYPE_REPAY_SLASH: 21,
  MSG_TYPE_SET_PARTICIPATION_EXCLUSION: 28,
}
export const RENEW = 'MSG_TYPE_RENEW_ONBOARDING'
export const VALIDATE = 'MSG_TYPE_VALIDATE_ONBOARDING'
export const WITHDRAW = 'MSG_TYPE_WITHDRAW_ONBOARDING_REQUEST'
export const SET_UNTIL = 'MSG_TYPE_SET_ACCREDITATION_EFFECTIVE_UNTIL'
export const REVOKE = 'MSG_TYPE_REVOKE_ACCREDITATION'
export const SLASH = 'MSG_TYPE_SLASH_PARTICIPATION_TRUST_DEPOSIT'
export const TRIGGER = 'MSG_TYPE_TRIGGER_RESOLVER'
export const REPAY = 'MSG_TYPE_REPAY_SLASH'
export const SET_EXCL = 'MSG_TYPE_SET_PARTICIPATION_EXCLUSION'

// Reason codes in the order of the spec table
export const REASONS = [
  'WRONG_STATE',
  'NGF_BLOCKED',
  'EGF_REQUIRED',
  'BARRED_IN_ECOSYSTEM',
  'VALIDATOR_NOT_ACTIVE',
  'COUNTERPARTY_BARRED',
  'ONBOARDING_PENDING',
  'NO_TRUST_UNITS',
  'OWNER_NETWORK_DEBT',
]

export const ELIGIBILITY_REASONS = [
  'NGF_BLOCKED',
  'EGF_REQUIRED',
  'BARRED_IN_ECOSYSTEM',
  'PARTICIPATION_BARRED',
  'CORPORATION_BARRED',
  'VALIDATOR_NOT_ACTIVE',
  'COUNTERPARTY_BARRED',
  'ONBOARDING_PENDING',
  'SUCCESSOR_BLOCKED',
  'ENTRY_LIMIT',
]

export const byMsg = (xs: string[]): string[] => [...new Set(xs)].sort((a, b) => MSG[a] - MSG[b])
export const byReason = (xs: string[]): string[] => REASONS.filter((r) => xs.includes(r))

export interface SchemaInfo {
  id: string
  ecosystem_id: string
  issuer_onboarding_mode: string
  verifier_onboarding_mode: string
  holder_onboarding_mode: string
  title: string
  description: string
}

// What the responses of earlier methods give at one height
export interface Env {
  h: number
  // ecosystem id -> controller corporation (owner of the ecosystem's vs_id)
  controller: Map<string, string>
  // verifiable service entry id -> current identifier
  vid: Map<string, string>
  // accreditation_max_entries_per_participation
  maxEntries: number
}

export interface View {
  row: AcRow
  id: string
  st: AcState
  deleted: boolean
  state: State
  renewal_pending: boolean
  active: boolean
  recognized: boolean
  excluded_above: boolean
  barred: boolean
  creation_path: string
  corp: string
  key: string
}

export interface Counts {
  [k: string]: number
}

export type Path = 'ROOT' | 'SELF_CREATED' | 'ONBOARDING'

const idOrNull = (v: unknown): string | null => (v === undefined || v === null || String(v) === '0' ? null : String(v))

export class Derived {
  readonly paths = new Map<string, Path>()
  schemas = new Map<string, SchemaInfo>()
  private viewCache = new Map<number, View[]>()
  private ptdCache = new Map<number, Map<string, PtdRow>>()
  private slashEvents: { height: number; key: string; schema: string; vs: string }[] = []

  constructor(
    readonly w: World,
    readonly gf: GfWorld
  ) {
    this.readPaths()
    for (const s of w.sanctions)
      if (s.kind === 'ECOSYSTEM_SLASH')
        this.slashEvents.push({
          height: s.height,
          key: key3(s.vs as string, s.schema as string, s.role as string),
          schema: s.schema as string,
          vs: s.vs as string,
        })
  }

  // creation_path of each entry: the creating event, or the genesis rule at the segment that first holds it
  private readPaths(): void {
    const modes = new Map<string, { issuer: string; verifier: string }>()
    for (const c of this.w.chains) {
      for (const s of c.appState.cs?.credential_schemas ?? [])
        modes.set(String(s.id), {
          issuer: String(s.issuer_onboarding_mode),
          verifier: String(s.verifier_onboarding_mode),
        })
      for (const e of c.appState.ac?.accreditations ?? []) {
        const id = String(e.id)
        if (this.paths.has(id)) continue
        const m = modes.get(String(e.schema_id))
        let p: Path = 'ONBOARDING'
        if (e.role === 'ECOSYSTEM' && idOrNull(e.validator_accreditation_id) === null) p = 'ROOT'
        else if (e.role === 'ISSUER' && m?.issuer === 'ISSUER_ONBOARDING_MODE_OPEN') p = 'SELF_CREATED'
        else if (
          e.role === 'VERIFIER' &&
          (m?.verifier === 'VERIFIER_ONBOARDING_MODE_OPEN' || m?.verifier === 'VERIFIER_ONBOARDING_MODE_CREDENTIAL')
        )
          p = 'SELF_CREATED'
        this.paths.set(id, p)
      }
      for (const b of c.blocks)
        for (const tx of b.txs) {
          if (tx.code !== 0) continue
          for (const ev of tx.events) {
            if (ev.module !== 'ac') continue
            const id = ev.attrs.accreditation_id
            if (id === undefined || this.paths.has(id)) continue
            if (ev.type === 'start_onboarding') this.paths.set(id, 'ONBOARDING')
            else if (ev.type === 'create_root_accreditation') this.paths.set(id, 'ROOT')
            else if (ev.type === 'self_create_accreditation') this.paths.set(id, 'SELF_CREATED')
          }
        }
    }
  }

  // Ledgers and rows

  ns(h: number): bigint {
    return this.w.timeNs(h)
  }
  private ptds(h: number): Map<string, PtdRow> {
    let m = this.ptdCache.get(h)
    if (!m) {
      m = new Map(this.w.livePtd(h).map((r) => [key3(r.vs, r.schema, r.role), r]))
      this.ptdCache.set(h, m)
    }
    return m
  }
  // the live deposit of a key
  ptd(key: string, h: number): PtdRow | undefined {
    return this.ptds(h).get(key)
  }
  ptdLedger(key: string, h: number): Ledger | null {
    const r = this.ptd(key, h)
    return r ? (r.ledger.at(h) as Ledger) : null
  }
  pBarred(key: string, h: number): boolean {
    const l = this.ptdLedger(key, h)
    return l !== null && (l.slash > 0n || l.excluded)
  }
  pExcluded(key: string, h: number): boolean {
    return this.ptdLedger(key, h)?.excluded === true
  }
  cBarred(corp: string, h: number): boolean {
    return this.w.tdBarred(corp, h)
  }
  cExcluded(corp: string, h: number): boolean {
    return this.w.tdLedger(corp, h)?.excluded === true
  }
  cDebt(corp: string, h: number): boolean {
    const l = this.w.tdLedger(corp, h)
    return l !== null && l.slash > 0n
  }

  // State and flags of every entry at a block

  views(h: number): View[] {
    const hit = this.viewCache.get(h)
    if (hit) return hit
    const w = this.w
    const T = this.ns(h)
    const rows = w.acAt(h)
    const byId = new Map<string, AcRow>(rows.map((r) => [r.id, r]))
    const out: View[] = []
    for (const r of rows) {
      const st = w.stateOf(r, h)
      const deleted = !w.liveAt(r.end, h)
      const key = key3(st.vs_id, st.schema_id, st.role)
      const corp = w.ownerOf(st.vs_id) as string
      const barred = this.pBarred(key, h) || this.cBarred(corp, h)
      const from = st.effective_from === null ? null : parseNs(st.effective_from)
      const until = st.effective_until === null ? null : parseNs(st.effective_until)
      const open = from !== null && from <= T && (until === null || until > T)
      let state: State
      if (deleted) state = (r.end as { reason: string }).reason as State
      else if (from === null) state = 'PENDING'
      else if (until !== null && until <= T) state = 'EXPIRED'
      else if (barred) state = 'BARRED'
      else if (from > T) state = 'FUTURE'
      else state = 'ACTIVE'
      const recognized = !deleted && open && !this.pExcluded(key, h) && !this.cExcluded(corp, h)
      // the walk over the validators, deleted entries included
      let excludedAbove = false
      const seen = new Set<string>([r.id])
      let next = st.validator_accreditation_id
      while (next !== null && !seen.has(next)) {
        seen.add(next)
        const a = byId.get(next)
        if (!a) break
        const ast = w.stateOf(a, h)
        const akey = key3(ast.vs_id, ast.schema_id, ast.role)
        if (this.pExcluded(akey, h) || this.cExcluded(w.ownerOf(ast.vs_id) as string, h)) {
          excludedAbove = true
          break
        }
        next = ast.validator_accreditation_id
      }
      out.push({
        row: r,
        id: r.id,
        st,
        deleted,
        state,
        renewal_pending: !deleted && st.onboarding_state === 'PENDING' && st.effective_from !== null,
        active: state === 'ACTIVE',
        recognized,
        excluded_above: excludedAbove,
        barred,
        creation_path: this.paths.get(r.id) ?? 'ONBOARDING',
        corp,
        key,
      })
    }
    this.viewCache.set(h, out)
    return out
  }

  view(id: string, h: number): View | undefined {
    return this.views(h).find((v) => v.id === id)
  }

  // The validator ids above an entry, deleted entries included, itself excluded
  ancestors(v: View, byId: Map<string, View>): string[] {
    const out: string[] = []
    const seen = new Set<string>([v.id])
    let next = v.st.validator_accreditation_id
    while (next !== null && !seen.has(next)) {
      seen.add(next)
      out.push(next)
      next = byId.get(next)?.st.validator_accreditation_id ?? null
    }
    return out
  }

  private byIdCache = new Map<number, Map<string, View>>()
  private byId(h: number): Map<string, View> {
    let m = this.byIdCache.get(h)
    if (!m) {
      m = new Map(this.views(h).map((v) => [v.id, v]))
      this.byIdCache.set(h, m)
    }
    return m
  }

  // a participation of a schema the genesis lacks belongs to no ecosystem
  ecoOrNull(schema: string): string | null {
    return this.schemas.get(schema)?.ecosystem_id ?? null
  }

  ecoOfSchema(schema: string): string {
    return (this.schemas.get(schema) as SchemaInfo).ecosystem_id
  }

  // Counters

  private countOf(vs: View[], extra = false): Counts {
    const c: Counts = { accreditations: 0 }
    for (const r of ROLE_ORDER) c[`accreditations_${ROLE_FIELD[r]}`] = 0
    for (const v of vs) {
      if (!v.active) continue
      c.accreditations++
      c[`accreditations_${ROLE_FIELD[v.st.role]}`]++
    }
    void extra
    return c
  }

  // accreditations seven-field breakdown by scope
  accCounts(
    kind: 'GLOBAL' | 'ECOSYSTEM' | 'CREDENTIAL_SCHEMA' | 'CORPORATION' | 'VERIFIABLE_SERVICE' | 'ACCREDITATION',
    id: string,
    h: number
  ): Counts {
    const views = this.views(h)
    if (kind === 'GLOBAL') return this.countOf(views)
    if (kind === 'ECOSYSTEM') return this.countOf(views.filter((v) => this.ecoOrNull(v.st.schema_id) === id))
    if (kind === 'CREDENTIAL_SCHEMA') return this.countOf(views.filter((v) => v.st.schema_id === id))
    if (kind === 'CORPORATION') return this.countOf(views.filter((v) => v.corp === id))
    if (kind === 'VERIFIABLE_SERVICE') return this.countOf(views.filter((v) => v.st.vs_id === id))
    const by = this.byId(h)
    const p = by.get(id)
    if (!p) return this.countOf([])
    return this.countOf(views.filter((v) => v.id !== id && this.ancestors(v, by).includes(id)))
  }

  // participations by scope with the seven-field breakdown (the ACCREDITATION kind has none)
  partCounts(
    kind: 'GLOBAL' | 'ECOSYSTEM' | 'CREDENTIAL_SCHEMA' | 'CORPORATION' | 'VERIFIABLE_SERVICE',
    id: string,
    h: number
  ): Counts {
    const c: Counts = { participations: 0 }
    for (const r of ROLE_ORDER) c[`participations_${ROLE_FIELD[r]}`] = 0
    for (const p of this.w.livePtd(h)) {
      const ok =
        kind === 'GLOBAL' ||
        (kind === 'ECOSYSTEM' && this.ecoOrNull(p.schema) === id) ||
        (kind === 'CREDENTIAL_SCHEMA' && p.schema === id) ||
        (kind === 'CORPORATION' && this.w.ownerOf(p.vs) === id) ||
        (kind === 'VERIFIABLE_SERVICE' && p.vs === id)
      if (!ok) continue
      c.participations++
      c[`participations_${ROLE_FIELD[p.role]}`]++
    }
    return c
  }

  // tu: the sum of the live deposits under a scope, as a scaled integer
  tuSum(kind: 'ECOSYSTEM' | 'CREDENTIAL_SCHEMA', id: string, h: number): bigint {
    let sum = 0n
    for (const p of this.w.livePtd(h)) {
      const ok = kind === 'ECOSYSTEM' ? this.ecoOrNull(p.schema) === id : p.schema === id
      if (ok) sum += (p.ledger.at(h) as Ledger).tu
    }
    return sum
  }

  // tu of the participation of an entry, through its key
  tuOfKey(key: string, h: number): bigint {
    return this.ptdLedger(key, h)?.tu ?? 0n
  }

  slashEventsOf(match: (e: { key: string; schema: string; vs: string }) => boolean, h: number): number {
    return this.slashEvents.filter((e) => e.height <= h && match(e)).length
  }

  children(id: string, h: number): Counts {
    const c: Counts = { children: 0 }
    for (const r of CHILD_ROLES) c[`children_${ROLE_FIELD[r]}`] = 0
    for (const v of this.views(h)) {
      if (v.deleted || v.st.validator_accreditation_id !== id) continue
      c.children++
      c[`children_${ROLE_FIELD[v.st.role]}`]++
    }
    return c
  }

  // The M5b counter fields of an Accreditation object
  accCounters(v: View, h: number): Record<string, any> {
    return {
      ...this.accCounts('ACCREDITATION', v.id, h),
      tu: decOut(this.tuOfKey(v.key, h)),
      ecosystem_slash_events: this.slashEventsOf((e) => e.key === v.key, h),
      ...this.children(v.id, h),
    }
  }

  // The fields of an ecosystem, schema or corporation
  ecoCounters(id: string, h: number): Record<string, any> {
    const tu = this.tuSum('ECOSYSTEM', id, h)
    return {
      ...this.accCounts('ECOSYSTEM', id, h),
      ...this.partCounts('ECOSYSTEM', id, h),
      tu: decOut(tu),
      ecosystem_slash_events: this.slashEventsOf((e) => this.ecoOrNull(e.schema) === id, h),
      fiat_value: decOut((tu * this.w.epochState(h).peg) / D18),
    }
  }
  schemaCounters(id: string, h: number): Record<string, any> {
    return {
      ...this.accCounts('CREDENTIAL_SCHEMA', id, h),
      ...this.partCounts('CREDENTIAL_SCHEMA', id, h),
      tu: decOut(this.tuSum('CREDENTIAL_SCHEMA', id, h)),
      ecosystem_slash_events: this.slashEventsOf((e) => e.schema === id, h),
    }
  }
  corpCounters(id: string, h: number): Record<string, any> {
    return { ...this.accCounts('CORPORATION', id, h), ...this.partCounts('CORPORATION', id, h) }
  }

  // The live pending entries whose live validator the corporation owns
  tasksOf(corp: string, h: number): View[] {
    const by = this.byId(h)
    return this.views(h).filter((v) => {
      if (v.deleted || v.st.onboarding_state !== 'PENDING') return false
      // an ended renewal is no task (L1973, L3035)
      if (v.state === 'EXPIRED') return false
      const w = v.st.validator_accreditation_id === null ? undefined : by.get(v.st.validator_accreditation_id)
      return w !== undefined && !w.deleted && w.corp === corp
    })
  }

  activeRoot(schema: string, h: number): string | null {
    const by = this.byId(h)
    for (const id of this.w.rootsOf(schema, h)) if (by.get(id)?.state === 'ACTIVE') return id
    return null
  }

  // Corporations, the governance predicates

  corpExists(id: string, h: number): boolean {
    return this.gf.corpExists(id, h) !== undefined
  }
  corpIds(h: number): string[] {
    return Object.values(this.gf.stateAt(h).corps)
      .filter((c) => c.created_height <= h)
      .map((c) => c.id)
      .sort((a, b) => Number(a) - Number(b))
  }
  ngfOk(corp: string, h: number): boolean {
    const s = this.gf.stateAt(h)
    const c = s.corps[corp]
    if (!c) return false
    const force = ngfInForce(s)
    if (force === undefined || c.accepted_ngf_version === force.version) return true
    return s.ngfDeadline !== null && this.ns(h) < parseNs(s.ngfDeadline)
  }
  // GF-CHECK-3 for (ecosystem, corporation) at the block: null when the governance framework cannot be evaluated
  gf3(eco: string, corp: string, h: number): boolean | null {
    const r = this.gf.check(h, eco, corp)
    return r.status === 200 ? r.body.passes : null
  }
  barOk(eco: string, corp: string, controller: string, h: number): boolean {
    return corp === controller || this.w.liveBarOf(eco, corp, h) === undefined
  }
  // eco_ok with the codes that fail; null when the governance framework cannot be evaluated
  ecoOk(eco: string, corp: string, controller: string, h: number): string[] | null {
    if (corp === controller) return []
    const g = this.gf3(eco, corp, h)
    if (g === null) return null
    const out: string[] = []
    if (!g) out.push('EGF_REQUIRED')
    if (!this.barOk(eco, corp, controller, h)) out.push('BARRED_IN_ECOSYSTEM')
    return out
  }

  // Actions

  // The actions of one entry for one corporation (null: the whole answer is not derivable at this block)
  actions(env: Env, v: View, forCorp: string | null): ActionSet | null {
    const h = env.h
    const w = this.w
    const T = this.ns(h)
    const st = v.st
    const eco = this.ecoOfSchema(st.schema_id)
    const C = env.controller.get(eco) ?? ''
    const O = v.corp
    const by = this.byId(h)
    const W = st.validator_accreditation_id === null ? undefined : by.get(st.validator_accreditation_id)
    const wLive = W !== undefined && !W.deleted
    const V = wLive ? (W as View).corp : null
    const wActive = wLive && (W as View).state === 'ACTIVE'
    const pRow = this.ptd(v.key, h)
    const pl = pRow ? (pRow.ledger.at(h) as Ledger) : null
    const pDebt = pl !== null && pl.slash > 0n
    const pTu = pl !== null && pl.tu > 0n
    const oDebt = this.cDebt(O, h)
    const sel = (x: string[] | null): string[] => x ?? []
    const needs: (string[] | null)[] = []
    const eo = (c: string): string[] => {
      const r = this.ecoOk(eco, c, C, h)
      needs.push(r)
      return sel(r)
    }

    interface Cell {
      offered: boolean
      conds: string[]
    }
    type Table = Map<string, Cell>
    const cell = (t: Table, a: string, offered: boolean, conds: string[] = []): void => {
      t.set(a, { offered, conds: byReason(conds) })
    }
    const singlePending = (): boolean => {
      const ids = pRow ? (pRow.ids.at(h) ?? []) : []
      return !ids.some((id) => {
        if (id === v.id) return false
        const o = by.get(id)
        return (
          o !== undefined &&
          !o.deleted &&
          o.st.validator_accreditation_id === st.validator_accreditation_id &&
          o.st.onboarding_state === 'PENDING'
        )
      })
    }
    const barOkV = (): boolean => V === null || this.barOk(eco, V, C, h)
    const barOkOf = (c: string): boolean => this.barOk(eco, c, C, h)
    const oClear = (): boolean => !this.pBarred(v.key, h) && !this.cBarred(O, h) && barOkOf(O)

    const live = !v.deleted
    const init = (names: string[]): Table => new Map(names.map((n) => [n, { offered: false, conds: [] }]))
    // Owner
    const owner: Table = live ? init([RENEW, WITHDRAW, SET_UNTIL, REVOKE]) : new Map()
    if (live) {
      const s = v.state
      const vstate = st.onboarding_state
      const pend = vstate === 'PENDING'
      if (v.creation_path === 'ONBOARDING') {
        if (s === 'PENDING' && pend) {
          cell(owner, WITHDRAW, true)
        } else if (s === 'ACTIVE' && !pend) {
          const c: string[] = []
          if (!wActive) c.push('VALIDATOR_NOT_ACTIVE')
          if (!barOkV()) c.push('COUNTERPARTY_BARRED')
          if (!singlePending()) c.push('ONBOARDING_PENDING')
          c.push(...eo(O))
          cell(owner, RENEW, true, c)
          cell(owner, REVOKE, true)
        } else if ((s === 'FUTURE' || s === 'BARRED') && !pend) {
          cell(owner, REVOKE, true)
        } else if (pend && ['ACTIVE', 'FUTURE', 'BARRED', 'EXPIRED'].includes(s)) {
          cell(owner, WITHDRAW, true)
          cell(owner, REVOKE, true)
        }
      } else if (['ACTIVE', 'FUTURE', 'BARRED'].includes(s) && !pend) {
        const c = eo(O)
        let rootOk = true
        if (v.creation_path === 'SELF_CREATED') {
          const from = parseNs(st.effective_from as string)
          const t = from > T ? from : T
          rootOk = w.rootsOf(st.schema_id, h).some((id) => {
            const r = by.get(id)
            if (!r) return false
            const rf = r.st.effective_from === null ? null : parseNs(r.st.effective_from)
            const ru = r.st.effective_until === null ? null : parseNs(r.st.effective_until)
            if (rf === null) return false
            return (rf <= t && (ru === null || ru > t)) || rf > t
          })
        }
        if (rootOk) cell(owner, SET_UNTIL, true, c)
        else cell(owner, SET_UNTIL, false)
        cell(owner, REVOKE, true)
      }
    }
    // Validator
    const validator: Table = live && wLive ? init([VALIDATE, SET_UNTIL, REVOKE, SLASH]) : new Map()
    if (live && wLive && v.creation_path !== 'ROOT') {
      const s = v.state
      const vstate = st.onboarding_state
      const pend = vstate === 'PENDING'
      const base = (): string[] => (wActive ? [] : ['VALIDATOR_NOT_ACTIVE'])
      const slashConds = (): string[] => {
        const c = base()
        if (!barOkV()) c.push('BARRED_IN_ECOSYSTEM')
        if (!pTu) c.push('NO_TRUST_UNITS')
        if (oDebt) c.push('OWNER_NETWORK_DEBT')
        return c
      }
      const validateConds = (): string[] => {
        const c = base()
        if (!oClear()) c.push('COUNTERPARTY_BARRED')
        c.push(...eo(V as string))
        return c
      }
      const plain = (): string[] => [...base(), ...eo(V as string)]
      if (v.creation_path === 'ONBOARDING') {
        if (s === 'PENDING' && pend) cell(validator, VALIDATE, true, validateConds())
        else if (pend && ['ACTIVE', 'FUTURE', 'BARRED', 'EXPIRED'].includes(s)) {
          // a renewal whose window has ended is neither validated nor given a new end (L524)
          if (s !== 'EXPIRED') {
            cell(validator, VALIDATE, true, validateConds())
            cell(validator, SET_UNTIL, true, plain())
          }
          cell(validator, REVOKE, true, plain())
          cell(validator, SLASH, true, slashConds())
        } else if (!pend && ['ACTIVE', 'FUTURE', 'BARRED'].includes(s)) {
          cell(validator, SET_UNTIL, true, plain())
          cell(validator, REVOKE, true, plain())
          cell(validator, SLASH, true, slashConds())
        }
      } else if (v.creation_path === 'SELF_CREATED' && !pend && ['ACTIVE', 'FUTURE', 'BARRED'].includes(s)) {
        cell(validator, REVOKE, true, plain())
        cell(validator, SLASH, true, slashConds())
      }
    }
    // Controller
    const controller: Table = init(live ? [REVOKE, SLASH, SET_EXCL] : [SLASH, SET_EXCL])
    const fromSet = st.effective_from !== null
    if (live) cell(controller, REVOKE, fromSet)
    {
      const c: string[] = []
      if (!pTu) c.push('NO_TRUST_UNITS')
      if (oDebt) c.push('OWNER_NETWORK_DEBT')
      cell(controller, SLASH, true, c)
      cell(controller, SET_EXCL, true)
    }
    // Ancestors: the corporations owning an active entry on the walk above E
    const ancestorCorps = new Set<string>()
    if (live) {
      const seen = new Set<string>([v.id])
      let next = st.validator_accreditation_id
      while (next !== null && !seen.has(next)) {
        seen.add(next)
        const a = by.get(next)
        if (!a || a.deleted) break
        if (a.state === 'ACTIVE') ancestorCorps.add(a.corp)
        next = a.st.validator_accreditation_id
      }
    }
    const ancestorTable = (X: string): Table => {
      const t: Table = new Map()
      cell(t, REVOKE, fromSet, fromSet ? eo(X) : [])
      {
        const c: string[] = []
        if (!barOkOf(X)) c.push('BARRED_IN_ECOSYSTEM')
        if (!pTu) c.push('NO_TRUST_UNITS')
        if (oDebt) c.push('OWNER_NETWORK_DEBT')
        cell(t, SLASH, fromSet, fromSet ? c : [])
      }
      cell(t, TRIGGER, v.state === 'ACTIVE')
      return t
    }

    const arrayOf = (t: Table, X: string, extra: string[] = []): string[] => {
      if (!this.ngfOk(X, h)) return []
      const a = [...t.entries()].filter(([, c]) => c.offered && c.conds.length === 0).map(([k]) => k)
      return byMsg([...a, ...extra])
    }
    const ownerArr = arrayOf(owner, O, pDebt ? [REPAY] : [])
    const validatorArr = V === null ? [] : arrayOf(validator, V)
    const controllerArr = arrayOf(controller, C)
    const out: ActionSet = {
      corporation_available_actions: ownerArr,
      validator_available_actions: validatorArr,
      controller_available_actions: controllerArr,
    }
    if (forCorp !== null) {
      if (!this.corpExists(forCorp, h)) {
        out.available_actions = []
        out.unavailable_actions = []
      } else {
        const X = forCorp
        const avail: string[] = []
        const cands = new Map<string, string[][]>()
        const addCand = (a: string, codes: string[]): void => {
          const l = cands.get(a) ?? []
          l.push(codes)
          cands.set(a, l)
        }
        const ngf = this.ngfOk(X, h)
        const consider = (t: Table, only?: string[]): void => {
          for (const [a, c] of t) {
            if (only && !only.includes(a)) continue
            if (!c.offered) addCand(a, ['WRONG_STATE'])
            else addCand(a, ngf ? c.conds : ['NGF_BLOCKED', ...c.conds])
          }
        }
        if (X === O) {
          avail.push(...ownerArr)
          consider(owner)
        }
        if (V !== null && X === V) {
          avail.push(...validatorArr)
          consider(validator)
        }
        if (X === C) {
          avail.push(...controllerArr)
          consider(controller)
        }
        if (ancestorCorps.has(X)) {
          const t = ancestorTable(X)
          avail.push(...arrayOf(t, X))
          consider(t)
        }
        const availableSet = new Set(avail)
        out.available_actions = byMsg(avail)
        out.unavailable_actions = byMsg([...cands.keys()])
          .filter((a) => !availableSet.has(a))
          .map((a) => ({ msg_type: a, reasons: byReason((cands.get(a) as string[][]).flat()) }))
      }
    }
    if (needs.some((n) => n === null)) return null
    return out
  }

  // The participation actions of a deposit (key vs/schema/role) for a corporation
  ptdActions(
    env: Env,
    vs: string,
    schema: string,
    role: string,
    forCorp: string
  ): { available_actions: string[]; unavailable_actions: { msg_type: string; reasons: string[] }[] } {
    const h = env.h
    const eco = this.ecoOfSchema(schema)
    const C = env.controller.get(eco) ?? ''
    const O = this.w.ownerOf(vs) as string
    if (!this.corpExists(forCorp, h)) return { available_actions: [], unavailable_actions: [] }
    const X = forCorp
    const l = this.ptdLedger(key3(vs, schema, role), h)
    const pDebt = l !== null && l.slash > 0n
    const pTu = l !== null && l.tu > 0n
    const oDebt = this.cDebt(O, h)
    const ngf = this.ngfOk(X, h)
    const avail: string[] = []
    const unavailable = new Map<string, string[]>()
    const add = (a: string, stateOk: boolean, conds: string[]): void => {
      if (stateOk && conds.length === 0 && ngf) avail.push(a)
      else unavailable.set(a, !stateOk ? ['WRONG_STATE'] : ngf ? conds : ['NGF_BLOCKED', ...conds])
    }
    if (X === O) add(REPAY, pDebt, [])
    if (X === C) {
      const c: string[] = []
      if (!pTu) c.push('NO_TRUST_UNITS')
      if (oDebt) c.push('OWNER_NETWORK_DEBT')
      add(SLASH, true, c)
      add(SET_EXCL, true, [])
    }
    const availSet = new Set(avail)
    return {
      available_actions: byMsg(avail),
      unavailable_actions: byMsg([...unavailable.keys()])
        .filter((a) => !availSet.has(a))
        .map((a) => ({ msg_type: a, reasons: byReason(unavailable.get(a) as string[]) })),
    }
  }

  // Onboarding eligibility of an entry for an applicant (vs, role); null when the entry is not a validator for the role
  eligibility(
    env: Env,
    v: View,
    applicantVs: string,
    applicantRole: string
  ): { eligible: boolean; reasons: string[] } | null | undefined {
    const h = env.h
    const sch = this.schemas.get(v.st.schema_id) as SchemaInfo
    if (validatorRoleOf(applicantRole, sch) !== v.st.role) return null
    const eco = sch.ecosystem_id
    const C = env.controller.get(eco) ?? ''
    const A = this.w.ownerOf(applicantVs) as string
    const key = key3(applicantVs, v.st.schema_id, applicantRole)
    const reasons: string[] = []
    if (!this.ngfOk(A, h)) reasons.push('NGF_BLOCKED')
    const ok = this.ecoOk(eco, A, C, h)
    if (ok === null) return undefined
    if (ok.includes('EGF_REQUIRED')) reasons.push('EGF_REQUIRED')
    if (!this.barOk(eco, A, C, h)) reasons.push('BARRED_IN_ECOSYSTEM')
    if (this.pBarred(key, h)) reasons.push('PARTICIPATION_BARRED')
    if (this.cBarred(A, h)) reasons.push('CORPORATION_BARRED')
    if (v.deleted || v.state !== 'ACTIVE') reasons.push('VALIDATOR_NOT_ACTIVE')
    if (!this.barOk(eco, v.corp, C, h)) reasons.push('COUNTERPARTY_BARRED')
    const by = this.byId(h)
    const row = this.ptd(key, h)
    const mine = (row ? (row.ids.at(h) ?? []) : [])
      .map((id) => by.get(id))
      .filter((x): x is View => x !== undefined && !x.deleted)
    const under = mine.filter((x) => x.st.validator_accreditation_id === v.id)
    if (under.some((x) => x.st.onboarding_state === 'PENDING')) reasons.push('ONBOARDING_PENDING')
    if (under.some((x) => x.st.onboarding_state === 'VALIDATED' && x.st.effective_until === null))
      reasons.push('SUCCESSOR_BLOCKED')
    if (under.length >= 2 || mine.length >= env.maxEntries) reasons.push('ENTRY_LIMIT')
    return { eligible: reasons.length === 0, reasons }
  }

  // Heights at which the derived state of some entry or a counter changed against the previous block
  flipHeights(): number[] {
    const out: number[] = []
    let prev = ''
    const w = this.w
    for (const c of w.chains)
      for (const b of c.blocks) {
        const sig = this.views(b.height)
          .map((v) => `${v.id}${v.state}${v.recognized ? 1 : 0}${v.excluded_above ? 1 : 0}${v.barred ? 1 : 0}`)
          .join(',')
        if (sig !== prev) out.push(b.height)
        prev = sig
        this.viewCache.delete(b.height - 3)
        this.byIdCache.delete(b.height - 3)
      }
    return out
  }
}

export interface ActionSet {
  corporation_available_actions: string[]
  validator_available_actions: string[]
  controller_available_actions: string[]
  available_actions?: string[]
  unavailable_actions?: { msg_type: string; reasons: string[] }[]
}

// The role of the validator entry that an onboarding of `role` needs under the schema's modes (MOD-AC-MSG-1-2-2)
export function validatorRoleOf(role: string, s: SchemaInfo): string | null {
  switch (role) {
    case 'ISSUER':
      if (s.issuer_onboarding_mode === 'ISSUER_ONBOARDING_MODE_GRANTOR_ONBOARDING_PROCESS') return 'ISSUER_GRANTOR'
      if (s.issuer_onboarding_mode === 'ISSUER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS') return 'ECOSYSTEM'
      return null
    case 'ISSUER_GRANTOR':
      return s.issuer_onboarding_mode === 'ISSUER_ONBOARDING_MODE_GRANTOR_ONBOARDING_PROCESS' ? 'ECOSYSTEM' : null
    case 'VERIFIER':
      if (s.verifier_onboarding_mode === 'VERIFIER_ONBOARDING_MODE_GRANTOR_ONBOARDING_PROCESS')
        return 'VERIFIER_GRANTOR'
      if (s.verifier_onboarding_mode === 'VERIFIER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS') return 'ECOSYSTEM'
      return null
    case 'VERIFIER_GRANTOR':
      return s.verifier_onboarding_mode === 'VERIFIER_ONBOARDING_MODE_GRANTOR_ONBOARDING_PROCESS' ? 'ECOSYSTEM' : null
    case 'HOLDER':
      return s.holder_onboarding_mode === 'HOLDER_ONBOARDING_MODE_ISSUER_ONBOARDING_PROCESS' ? 'ISSUER' : null
    default:
      return null
  }
}
