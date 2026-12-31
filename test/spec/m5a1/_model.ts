// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The expected accreditations, participation deposits, schema root lists and activity items, built from the
// recordings by the rules of the spec. No src/ import.
import {
  type BlockR,
  type ChainR,
  chainOf,
  D18,
  dec,
  decOut,
  decodeAcMsg,
  type Ev,
  genTime,
  jattr,
  NS,
  parseNs,
  renderNs,
  type TxR,
  wholeSecond,
} from './_recording'

// A value that changes over the blocks: the value at a height is the last one set at or before it
export class Tl<T> {
  private xs: { h: number; v: T }[] = []
  constructor(h?: number, v?: T) {
    if (h !== undefined) this.xs.push({ h, v: v as T })
  }
  set(h: number, v: T): void {
    this.xs.push({ h, v })
  }
  at(h: number): T | undefined {
    let r: T | undefined
    for (const x of this.xs) {
      if (x.h > h) break
      r = x.v
    }
    return r
  }
  get last(): T {
    return this.xs[this.xs.length - 1].v
  }
  get heights(): number[] {
    return this.xs.map((x) => x.h)
  }
}

export type EndReason = 'REVOKED' | 'SLASHED' | 'EXPIRED' | 'WITHDRAWN' | 'EMPTIED' | 'GENESIS_REMOVED'

export interface End {
  height: number
  at: string
  reason: EndReason
  tx_hash: string | null
  // block of the expire_accreditation event, null until then and for good after a skip
  swept: number | null
  // the item of the message that ended the entry carries the marker (rule 2 and the message ends)
  carried: boolean
  skipped: boolean
  // the block of a sweep event that arrives after a skipped sweep: its item changes nothing of the marker (`swept_height`
  // stays null for good, L1056), and the entry leaves the lists there, as on chain (rule 4)
  laterSweepAt?: number
}

export interface AcState {
  id: string
  schema_id: string
  role: string
  vs_id: string
  created: string
  effective_from: string | null
  effective_until: string | null
  validation_fees: string
  issuance_fees: string
  verification_fees: string
  validator_accreditation_id: string | null
  onboarding_state: 'PENDING' | 'VALIDATED'
  onboarding_exp: string | null
  onboarding_last_state_change: string
  onboarding_fees: string
  onboarding_deposit: string
  onboarding_funding_account: string
  onboarding_summary_digest: string
  issuance_fee_discount: string
  verification_fee_discount: string
  vua_reward_rate: string | null
}

export const AC_FIELDS: (keyof AcState)[] = [
  'id',
  'schema_id',
  'role',
  'vs_id',
  'created',
  'effective_from',
  'effective_until',
  'validation_fees',
  'issuance_fees',
  'verification_fees',
  'validator_accreditation_id',
  'onboarding_state',
  'onboarding_exp',
  'onboarding_last_state_change',
  'onboarding_fees',
  'onboarding_deposit',
  'onboarding_funding_account',
  'onboarding_summary_digest',
  'issuance_fee_discount',
  'verification_fee_discount',
  'vua_reward_rate',
]

export interface AcRow {
  seq: number
  id: string
  genesis: boolean
  createdHeight: number
  states: Tl<AcState>
  end: End | null
}

export interface Ledger {
  tu: bigint
  fiat: bigint
  slash: bigint
  unrepaidFiat: bigint
  count: number
  excluded: boolean
}

export interface PtdRow {
  seq: number
  genesis: boolean
  vs: string
  schema: string
  role: string
  createdHeight: number
  ids: Tl<string[]>
  ledger: Tl<Ledger>
  end: End | null
}

export interface Item {
  height: number
  origin: 'TX' | 'PROPOSAL' | 'END_BLOCK' | 'GENESIS'
  time: string
  ns: bigint
  tx_hash: string | null
  msg_index: number | null
  proposal_id: string | null
  module: string | null
  type: string | null
  msg: string | null
  entity_type: string
  entity_key: string
  // the stored fields the item sets, with their values after it
  changes: Record<string, any>
  // keys of `changes` that may be present or absent
  optional: string[]
  // values before the item for the keys given; null = not checked
  previous: Record<string, any> | null
  // entries the event is linked to (membership), null = not checked
  vs_ids: string[] | null
  // the acting corporation of the item is not modelled; the owners of the linked entries are
  signerless: boolean
}

export const MARKER_KEYS = ['deleted', 'deleted_at', 'deleted_height', 'swept_height', 'end_reason', 'deleted_tx_hash']

export const key3 = (vs: string, schema: string, role: string): string => `${vs}/${schema}/${role}`

export const ZERO_LEDGER: Ledger = { tu: 0n, fiat: 0n, slash: 0n, unrepaidFiat: 0n, count: 0, excluded: false }

const MSG_OF: Record<string, string> = {
  start_onboarding: 'MsgStartOnboarding',
  renew_onboarding: 'MsgRenewOnboarding',
  validate_onboarding: 'MsgValidateOnboarding',
  withdraw_onboarding_request: 'MsgWithdrawOnboardingRequest',
  create_root_accreditation: 'MsgCreateRootAccreditation',
  self_create_accreditation: 'MsgSelfCreateAccreditation',
  set_accreditation_effective_until: 'MsgSetAccreditationEffectiveUntil',
  revoke_accreditation: 'MsgRevokeAccreditation',
  trigger_resolver: 'MsgTriggerResolver',
}
const URL_OF: Record<string, string> = Object.fromEntries(
  Object.entries(MSG_OF).map(([k, v]) => [k, `/verana.ac.v1.${v}`])
)

const coinAmount = (v: string | undefined): string => {
  if (!v) return '0'
  const m = /^(\d+)/.exec(v)
  return m ? m[1] : '0'
}
const big = (_k: string, v: unknown): unknown => (typeof v === 'bigint' ? v.toString() : v)
export const same = (a: unknown, b: unknown): boolean => JSON.stringify(a, big) === JSON.stringify(b, big)
const idNull = (v: any): string | null =>
  v === undefined || v === null || v === '' || String(v) === '0' ? null : String(v)
const timeNull = (v: any): string | null => genTime(v)

export interface BatchCtx {
  c: ChainR
  b: BlockR
  tx: TxR | null
  msgIndex: number | null
  proposal: string | null
  evs: Ev[]
  // slash events seen in the batch, as key3
  slashed: Set<string>
}

export class World {
  readonly chains: ChainR[]
  readonly ac = new Map<string, AcRow>()
  readonly ptd: PtdRow[] = []
  readonly roots = new Map<string, Tl<string[]>>()
  readonly vsOwner = new Map<string, string>()
  readonly items: Item[] = []
  readonly changeHeights = new Set<number>()
  readonly segStarts: number[] = []
  readonly restart: {
    height: number
    ac: { added: string[]; different: string[]; removed: string[]; kept: string[] }
    ptd: { added: string[]; different: string[]; removed: string[]; kept: string[] }
  }[] = []
  // heights at which an expire event swept entries, and how many
  readonly sweeps = new Map<number, string[]>()
  private seq = 0
  private blockIndex = new Map<number, BlockR>()
  private chainIndex = new Map<number, ChainR>()

  constructor(chains: ChainR[]) {
    this.chains = chains
    chains.forEach((c, i) => {
      for (const b of c.blocks) {
        this.blockIndex.set(b.height, b)
        this.chainIndex.set(b.height, c)
      }
      if (!c.continuation) {
        this.segStarts.push(c.initialHeight)
        this.seed(c, i === 0)
      }
      for (const b of c.blocks) this.block(c, b)
    })
  }

  get firstHeight(): number {
    return this.chains[0].initialHeight
  }
  get lastHeight(): number {
    return this.chains[this.chains.length - 1].lastHeight
  }
  blockAt(h: number): BlockR {
    const b = this.blockIndex.get(h)
    if (!b) throw new Error(`no block ${h}`)
    return b
  }
  timeNs(h: number): bigint {
    return this.blockAt(h).ns
  }
  timeOf(h: number): string {
    return this.blockAt(h).time
  }
  chainOf(h: number): ChainR {
    return chainOf(this.chains, h)
  }
  segmentOf(h: number): ChainR {
    return this.chainIndex.get(h) as ChainR
  }
  // the genesis time of the segment that starts at h
  genesisNs(h: number): bigint {
    const c = this.chains.find((x) => x.initialHeight === h && !x.continuation) as ChainR
    return parseNs(c.genesisTime)
  }
  // the first block whose time is at or after the instant, none past the last block
  firstBlockAtOrAfter(ns: bigint): number | null {
    for (const c of this.chains) for (const b of c.blocks) if (b.ns >= ns) return b.height
    return null
  }

  // Rows at a height

  liveAt(end: End | null, h: number): boolean {
    return end === null || end.height > h
  }
  acAt(h: number): AcRow[] {
    return [...this.ac.values()].filter((r) => r.createdHeight <= h)
  }
  stateOf(r: AcRow, h: number): AcState {
    return r.states.at(h) as AcState
  }
  liveAc(h: number): AcRow[] {
    return this.acAt(h).filter((r) => this.liveAt(r.end, h))
  }
  ptdAt(h: number): PtdRow[] {
    return this.ptd.filter((r) => r.createdHeight <= h)
  }
  livePtd(h: number): PtdRow[] {
    return this.ptdAt(h).filter((r) => this.liveAt(r.end, h))
  }
  // the live row of a key, else the latest deleted one created at or before h
  ptdOf(vs: string, schema: string, role: string, h: number): PtdRow | undefined {
    const rows = this.ptdAt(h).filter((r) => r.vs === vs && r.schema === schema && r.role === role)
    return rows.find((r) => this.liveAt(r.end, h)) ?? rows[rows.length - 1]
  }
  ownerOf(vs: string): string | null {
    return this.vsOwner.get(vs) ?? null
  }
  rootsOf(schema: string, h: number): string[] {
    return this.roots.get(schema)?.at(h) ?? []
  }
  // the entry a validator id names: its row, whatever its state
  rowOf(id: string | null): AcRow | undefined {
    return id === null ? undefined : this.ac.get(id)
  }
  validatorVs(r: AcRow, h: number): string | null {
    const v = this.stateOf(r, h).validator_accreditation_id
    const vr = this.rowOf(v)
    return vr ? this.stateOf(vr, h).vs_id : null
  }
  // marker of an end at a height (the DeletedMarker fields of a response)
  markerAt(end: End | null, h: number): Record<string, any> {
    if (end === null || end.height > h) {
      return {
        deleted: false,
        deleted_at: null,
        deleted_height: null,
        swept_height: null,
        end_reason: null,
        deleted_tx_hash: null,
      }
    }
    return {
      deleted: true,
      deleted_at: end.at,
      deleted_height: String(end.height),
      swept_height: end.swept !== null && end.swept <= h ? String(end.swept) : null,
      end_reason: end.reason,
      deleted_tx_hash: end.tx_hash,
    }
  }
  // block time of the latest item of an entity at or before h
  lastItemTime(type: string, key: string, h: number, only?: string): string | null {
    let best: Item | null = null
    for (const it of this.items) {
      if (it.entity_type !== type || it.entity_key !== key || it.height > h) continue
      if (only !== undefined && it.type !== only) continue
      if (best === null || it.ns >= best.ns) best = it
    }
    return best === null ? null : best.time
  }

  // Seeding from the genesis app_state

  private acStateOfGenesis(e: any): AcState {
    return {
      id: String(e.id),
      schema_id: String(e.schema_id),
      role: String(e.role),
      vs_id: String(e.vs_id),
      created: timeNull(e.created) as string,
      effective_from: timeNull(e.effective_from),
      effective_until: timeNull(e.effective_until),
      validation_fees: String(e.validation_fees ?? '0'),
      issuance_fees: String(e.issuance_fees ?? '0'),
      verification_fees: String(e.verification_fees ?? '0'),
      validator_accreditation_id: idNull(e.validator_accreditation_id),
      onboarding_state: e.onboarding_state,
      onboarding_exp: timeNull(e.onboarding_exp),
      onboarding_last_state_change: timeNull(e.onboarding_last_state_change) as string,
      onboarding_fees: String(e.onboarding_fees ?? '0'),
      onboarding_deposit: String(e.onboarding_deposit ?? '0'),
      onboarding_funding_account: String(e.onboarding_funding_account ?? ''),
      onboarding_summary_digest: String(e.onboarding_summary_digest ?? ''),
      issuance_fee_discount: String(e.issuance_fee_discount ?? '0.000000000000000000'),
      verification_fee_discount: String(e.verification_fee_discount ?? '0.000000000000000000'),
      vua_reward_rate: e.vua_reward_rate === null || e.vua_reward_rate === undefined ? null : String(e.vua_reward_rate),
    }
  }

  private ledgerOfGenesis(e: any): Ledger {
    return {
      tu: dec(e.tu),
      fiat: dec(e.fiat_cost),
      slash: dec(e.unrepaid_slash),
      unrepaidFiat: dec(e.unrepaid_fiat),
      count: Number(e.slash_count ?? 0),
      excluded: e.excluded === true,
    }
  }

  private seed(c: ChainR, first: boolean): void {
    const g = c.appState
    const h = c.initialHeight
    const gt = c.genesisTime
    const rec = {
      height: h,
      ac: { added: [] as string[], different: [] as string[], removed: [] as string[], kept: [] as string[] },
      ptd: { added: [] as string[], different: [] as string[], removed: [] as string[], kept: [] as string[] },
    }
    this.restart.push(rec)

    for (const v of g.vs?.verifiable_services ?? [])
      if (!this.vsOwner.has(String(v.id))) this.vsOwner.set(String(v.id), String(v.corporation_id))

    // the root lists of the schemas
    for (const s of g.cs?.credential_schemas ?? []) {
      const list: string[] = (s.root_accreditation_ids ?? []).map(String)
      const tl = this.roots.get(String(s.id))
      if (!tl) this.roots.set(String(s.id), new Tl(h, list))
      else if (!same(tl.last, list)) tl.set(h, list)
    }

    // accreditations
    const later: (() => void)[] = []
    const seenAc = new Set<string>()
    for (const e of g.ac?.accreditations ?? []) {
      const st = this.acStateOfGenesis(e)
      seenAc.add(st.id)
      const row = this.ac.get(st.id)
      if (row && row.end !== null) {
        rec.ac.kept.push(st.id)
        continue
      }
      if (row) {
        if (same(row.states.last, st)) {
          rec.ac.kept.push(st.id)
          continue
        }
        rec.ac.different.push(st.id)
        row.states.set(h, st)
        later.push(() =>
          this.genesisItem('ACCREDITATION', st.id, h, gt, { ...st }, ['id', 'modified'], this.acVs(st, h))
        )
        continue
      }
      rec.ac.added.push(st.id)
      const n: AcRow = { seq: this.seq++, id: st.id, genesis: true, createdHeight: h, states: new Tl(h, st), end: null }
      this.ac.set(st.id, n)
      later.push(() => this.genesisItem('ACCREDITATION', st.id, h, gt, { ...st }, ['id', 'modified'], this.acVs(st, h)))
    }
    for (const f of later) f()
    if (!first) {
      for (const r of this.ac.values()) {
        if (r.end !== null || seenAc.has(r.id)) continue
        r.end = {
          height: h,
          at: gt,
          reason: 'GENESIS_REMOVED',
          tx_hash: null,
          swept: null,
          carried: true,
          skipped: false,
        }
        rec.ac.removed.push(r.id)
        this.genesisItem(
          'ACCREDITATION',
          r.id,
          h,
          gt,
          this.markerChanges(r.end),
          ['swept_height', 'modified'],
          this.acVs(this.stateOf(r, h), h)
        )
      }
    }

    // participation deposits
    const seenPtd = new Set<string>()
    for (const e of g.td?.participation_trust_deposits ?? []) {
      const k = key3(String(e.vs_id), String(e.schema_id), String(e.role))
      seenPtd.add(k)
      const ids: string[] = (e.accreditation_ids ?? []).map(String)
      const ledger = this.ledgerOfGenesis(e)
      const live = this.ptd.find((r) => key3(r.vs, r.schema, r.role) === k && r.end === null)
      if (live) {
        if (same(live.ids.last, ids) && same(live.ledger.last, ledger)) {
          rec.ptd.kept.push(k)
          continue
        }
        rec.ptd.different.push(k)
        live.ids.set(h, ids)
        live.ledger.set(h, ledger)
        this.genesisItem('PARTICIPATION_TRUST_DEPOSIT', k, h, gt, this.ptdFull(live, h), [], [live.vs])
        continue
      }
      rec.ptd.added.push(k)
      const row: PtdRow = {
        seq: this.seq++,
        genesis: true,
        vs: String(e.vs_id),
        schema: String(e.schema_id),
        role: String(e.role),
        createdHeight: h,
        ids: new Tl(h, ids),
        ledger: new Tl(h, ledger),
        end: null,
      }
      this.ptd.push(row)
      this.genesisItem('PARTICIPATION_TRUST_DEPOSIT', k, h, gt, this.ptdFull(row, h), [], [row.vs])
    }
    if (!first) {
      for (const r of this.ptd) {
        const k = key3(r.vs, r.schema, r.role)
        if (r.end !== null || seenPtd.has(k)) continue
        r.end = {
          height: h,
          at: gt,
          reason: 'GENESIS_REMOVED',
          tx_hash: null,
          swept: null,
          carried: true,
          skipped: false,
        }
        rec.ptd.removed.push(k)
        this.genesisItem('PARTICIPATION_TRUST_DEPOSIT', k, h, gt, this.markerChanges(r.end), ['swept_height'], [r.vs])
      }
    }
  }

  private markerChanges(end: End): Record<string, any> {
    return {
      deleted: true,
      deleted_at: end.at,
      deleted_height: String(end.height),
      end_reason: end.reason,
      deleted_tx_hash: end.tx_hash,
    }
  }

  private acVs(st: AcState, h: number): string[] {
    const v = this.rowOf(st.validator_accreditation_id)
    const out = [st.vs_id]
    if (v) {
      const vs = this.stateOf(v, h)?.vs_id ?? v.states.last.vs_id
      if (!out.includes(vs)) out.push(vs)
    }
    return out
  }

  ptdFull(r: PtdRow, h: number): Record<string, any> {
    const l = r.ledger.at(h) as Ledger
    return {
      vs_id: r.vs,
      schema_id: r.schema,
      role: r.role,
      accreditation_ids: r.ids.at(h),
      tu: decOut(l.tu),
      fiat_cost: decOut(l.fiat),
      unrepaid_slash: decOut(l.slash),
      unrepaid_fiat: decOut(l.unrepaidFiat),
      slash_count: l.count,
      excluded: l.excluded,
    }
  }

  // `modified` is the block time of the latest ActivityItem of the entry (L2527), and a GENESIS item is one (L796, L950):
  // an item of an entity that has `modified` may carry it, equal to the genesis time
  private genesisItem(
    type: string,
    key: string,
    h: number,
    time: string,
    changes: Record<string, any>,
    optional: string[],
    vs: string[]
  ): void {
    this.changeHeights.add(h)
    this.items.push({
      height: h,
      origin: 'GENESIS',
      time,
      ns: parseNs(time),
      tx_hash: null,
      msg_index: null,
      proposal_id: null,
      module: null,
      type: null,
      msg: null,
      entity_type: type,
      entity_key: key,
      changes,
      optional,
      previous: {},
      vs_ids: vs,
      signerless: true,
    })
  }

  private eventItem(ctx: BatchCtx, ev: Ev | null, type: string, key: string): Item {
    const b = ctx.b
    this.changeHeights.add(b.height)
    const end = ctx.tx === null
    return {
      height: b.height,
      origin: end ? 'END_BLOCK' : ctx.proposal ? 'PROPOSAL' : 'TX',
      time: b.time,
      ns: b.ns,
      tx_hash: ctx.tx?.hash ?? null,
      msg_index: ctx.msgIndex,
      proposal_id: ctx.proposal,
      module: ev ? (ev.module ?? 'ac') : null,
      type: ev ? ev.type : null,
      msg: null,
      entity_type: type,
      entity_key: key,
      changes: {},
      optional: ['modified'],
      previous: null,
      vs_ids: null,
      signerless: end,
    }
  }

  // Blocks

  private block(c: ChainR, b: BlockR): void {
    this.tick(b, null)
    for (const tx of b.txs) {
      if (tx.code !== 0) continue
      const groups = new Map<number | null, Ev[]>()
      for (const ev of tx.events) {
        const list = groups.get(ev.msgIndex) ?? []
        list.push(ev)
        groups.set(ev.msgIndex, list)
      }
      for (const [mi, evs] of groups) {
        if (mi === null) continue
        const exec = evs.find((e) => e.type === 'cosmos.group.v1.EventExec')
        const ctx: BatchCtx = {
          c,
          b,
          tx,
          msgIndex: mi,
          proposal: exec ? String(jattr(exec, 'proposal_id')) : null,
          evs,
          slashed: new Set(),
        }
        this.batch(ctx)
      }
    }
    if (b.finalize.length > 0) {
      this.batch({ c, b, tx: null, msgIndex: null, proposal: null, evs: b.finalize, slashed: new Set() })
    }
  }

  // Rule 1: a VALIDATED entry whose end is at or before the block time ends at the start of the block, by time
  private tick(b: BlockR, ctx: BatchCtx | null): void {
    for (const r of this.ac.values()) {
      if (r.end !== null || r.createdHeight > b.height) continue
      const st = r.states.last
      if (st.onboarding_state !== 'VALIDATED' || st.effective_until === null) continue
      if (parseNs(st.effective_until) > b.ns) continue
      r.end = {
        height: b.height,
        at: st.effective_until,
        reason: 'EXPIRED',
        tx_hash: ctx?.tx?.hash ?? null,
        swept: null,
        carried: ctx !== null,
        skipped: false,
      }
      this.changeHeights.add(b.height)
    }
  }

  private msgOf(ctx: BatchCtx, ev: Ev): any {
    if (ev.attrs.msg !== undefined) return JSON.parse(ev.attrs.msg)
    const url = URL_OF[ev.type]
    const m = ctx.tx?.msgs[ctx.msgIndex as number]
    if (m && url && m.url === url) return decodeAcMsg(url, m.value)
    throw new Error(`no message for ${ev.type} at ${ctx.b.height}`)
  }

  private deposit(ctx: BatchCtx, vs: string, schema: string, role: string): { row: PtdRow; created: boolean } {
    const live = this.ptd.find((r) => r.vs === vs && r.schema === schema && r.role === role && r.end === null)
    if (live) return { row: live, created: false }
    const h = ctx.b.height
    const row: PtdRow = {
      seq: this.seq++,
      genesis: false,
      vs,
      schema,
      role,
      createdHeight: h,
      ids: new Tl(h, []),
      ledger: new Tl(h, { ...ZERO_LEDGER }),
      end: null,
    }
    this.ptd.push(row)
    this.changeHeights.add(h)
    return { row, created: true }
  }

  private batch(ctx: BatchCtx): void {
    const touched = new Map<PtdRow, Item | null>()
    const acTouched = new Set<AcRow>()
    for (const ev of ctx.evs) this.event(ctx, ev, touched, acTouched)
    // ends set in the past (rule 2): the entries the batch changed that are now due
    if (ctx.tx !== null) {
      const before = new Map<AcRow, End | null>([...acTouched].map((r) => [r, r.end]))
      this.tick(ctx.b, ctx)
      for (const r of acTouched) {
        if (before.get(r) === null && r.end !== null) {
          const last = [...this.items]
            .reverse()
            .find((i) => i.entity_type === 'ACCREDITATION' && i.entity_key === r.id && i.height === ctx.b.height)
          if (last) {
            Object.assign(last.changes, this.markerChanges(r.end))
            last.optional = [...new Set([...last.optional, 'swept_height'])]
          }
        }
      }
    }
    // rule 4: a participation the batch changed is deleted when empty
    for (const [row, last] of touched) {
      if (row.end !== null) continue
      const l = row.ledger.last
      const empty =
        row.ids.last.length === 0 && l.tu === 0n && l.fiat === 0n && l.slash === 0n && l.count === 0 && !l.excluded
      if (!empty) continue
      row.end = {
        height: ctx.b.height,
        at: ctx.b.time,
        reason: 'EMPTIED',
        tx_hash: ctx.tx?.hash ?? null,
        swept: null,
        carried: last !== null,
        skipped: false,
      }
      this.changeHeights.add(ctx.b.height)
      if (last) {
        Object.assign(last.changes, this.markerChanges(row.end))
        last.optional = [...new Set([...last.optional, 'swept_height'])]
      }
    }
  }

  private acItem(ctx: BatchCtx, ev: Ev, r: AcRow, before: AcState | null, after: AcState, msg: string | null): Item {
    const it = this.eventItem(ctx, ev, 'ACCREDITATION', r.id)
    it.msg = msg ?? MSG_OF[ev.type] ?? null
    it.vs_ids = this.acVs(after, ctx.b.height)
    if (before === null) {
      it.changes = { ...after }
      it.optional = ['id', 'modified']
      it.previous = {}
    } else {
      const changes: Record<string, any> = {}
      const previous: Record<string, any> = {}
      for (const k of AC_FIELDS) {
        if (!same(before[k], after[k])) {
          changes[k] = after[k]
          previous[k] = before[k]
        }
      }
      it.changes = changes
      it.previous = previous
    }
    this.items.push(it)
    return it
  }

  private ptdItem(
    ctx: BatchCtx,
    ev: Ev,
    row: PtdRow,
    created: boolean,
    msg: string | null,
    touched: Map<PtdRow, Item | null>
  ): void {
    const h = ctx.b.height
    const it = this.eventItem(ctx, ev, 'PARTICIPATION_TRUST_DEPOSIT', key3(row.vs, row.schema, row.role))
    it.msg = msg
    it.vs_ids = [row.vs]
    if (created) {
      it.changes = {
        vs_id: row.vs,
        schema_id: row.schema,
        role: row.role,
        accreditation_ids: row.ids.at(h),
      }
      it.optional = ['id', 'modified', 'tu', 'fiat_cost', 'unrepaid_slash', 'unrepaid_fiat', 'slash_count', 'excluded']
      it.previous = {}
    } else {
      it.changes = { accreditation_ids: row.ids.at(h) }
      it.previous = null
    }
    this.items.push(it)
    touched.set(row, it)
  }

  private addId(ctx: BatchCtx, ev: Ev, st: AcState, touched: Map<PtdRow, Item | null>, msg: string | null): void {
    const { row, created } = this.deposit(ctx, st.vs_id, st.schema_id, st.role)
    const ids = [...row.ids.last, st.id]
    row.ids.set(ctx.b.height, ids)
    this.ptdItem(ctx, ev, row, created, msg, touched)
  }

  private removeId(ctx: BatchCtx, ev: Ev, st: AcState, touched: Map<PtdRow, Item | null>, msg: string | null): void {
    const row = this.ptd.find(
      (r) => r.vs === st.vs_id && r.schema === st.schema_id && r.role === st.role && r.end === null
    )
    if (!row) return
    const ids = row.ids.last.filter((x) => x !== st.id)
    row.ids.set(ctx.b.height, ids)
    this.ptdItem(ctx, ev, row, false, msg, touched)
  }

  private rootItem(ctx: BatchCtx, ev: Ev, schema: string, list: string[], msg: string | null): void {
    const tl = this.roots.get(schema)
    if (tl) tl.set(ctx.b.height, list)
    else this.roots.set(schema, new Tl(ctx.b.height, list))
    const it = this.eventItem(ctx, ev, 'CREDENTIAL_SCHEMA', schema)
    it.msg = msg
    it.changes = { root_accreditation_ids: list }
    it.vs_ids = null
    this.items.push(it)
  }

  private endAc(ctx: BatchCtx, r: AcRow, reason: EndReason, at: string): End {
    const end: End = {
      height: ctx.b.height,
      at,
      reason,
      tx_hash: ctx.tx?.hash ?? null,
      swept: null,
      carried: true,
      skipped: false,
    }
    r.end = end
    this.changeHeights.add(ctx.b.height)
    return end
  }

  private event(ctx: BatchCtx, ev: Ev, touched: Map<PtdRow, Item | null>, acTouched: Set<AcRow>): void {
    const a = ev.attrs
    const h = ctx.b.height
    // the synthetic skipped event carries no module attribute; the real ones do
    const key = `${ev.module ?? (ev.type === 'expire_accreditation_skipped' ? 'ac' : 'sdk')}/${ev.type}`
    const now = (): string => wholeSecond(a.now)
    switch (key) {
      case 'co/create_corporation':
        this.vsOwner.set(a.vs_id, a.corporation_id)
        return
      case 'vs/register_verifiable_service':
        this.vsOwner.set(a.vs_id, a.corporation_id)
        return
      case 'ac/start_onboarding': {
        const m = this.msgOf(ctx, ev)
        const st: AcState = {
          id: a.accreditation_id,
          schema_id: a.schema_id,
          role: a.role,
          vs_id: a.vs_id,
          created: now(),
          effective_from: null,
          effective_until: null,
          validation_fees: String(m.validation_fees ?? '0'),
          issuance_fees: String(m.issuance_fees ?? '0'),
          verification_fees: String(m.verification_fees ?? '0'),
          validator_accreditation_id: idNull(a.validator_accreditation_id),
          onboarding_state: 'PENDING',
          onboarding_exp: null,
          onboarding_last_state_change: now(),
          onboarding_fees: coinAmount(a.onboarding_fees),
          onboarding_deposit: coinAmount(a.onboarding_deposit),
          onboarding_funding_account: a.onboarding_funding_account ?? '',
          onboarding_summary_digest: '',
          issuance_fee_discount: '0.000000000000000000',
          verification_fee_discount: '0.000000000000000000',
          vua_reward_rate:
            m.vua_reward_rate === null || m.vua_reward_rate === undefined ? null : String(m.vua_reward_rate),
        }
        const r: AcRow = {
          seq: this.seq++,
          id: st.id,
          genesis: false,
          createdHeight: h,
          states: new Tl(h, st),
          end: null,
        }
        this.ac.set(st.id, r)
        this.acItem(ctx, ev, r, null, st, null)
        this.addId(ctx, ev, st, touched, MSG_OF[ev.type])
        return
      }
      case 'ac/create_root_accreditation':
      case 'ac/self_create_accreditation': {
        const m = this.msgOf(ctx, ev)
        const root = ev.type === 'create_root_accreditation'
        const role = root ? 'ECOSYSTEM' : a.role
        const from = a.effective_from !== undefined ? wholeSecond(a.effective_from) : timeNull(m.effective_from)
        const until = m.effective_until ? wholeSecond(String(m.effective_until)) : null
        const issuer = role === 'ISSUER'
        const st: AcState = {
          id: a.accreditation_id,
          schema_id: a.schema_id,
          role,
          vs_id: a.vs_id,
          created: now(),
          effective_from: from,
          effective_until: until,
          validation_fees: root || issuer ? String(m.validation_fees ?? '0') : '0',
          issuance_fees: root ? String(m.issuance_fees ?? '0') : '0',
          verification_fees: root || issuer ? String(m.verification_fees ?? '0') : '0',
          validator_accreditation_id: root ? null : idNull(a.validator_accreditation_id),
          onboarding_state: 'VALIDATED',
          onboarding_exp: null,
          onboarding_last_state_change: now(),
          onboarding_fees: '0',
          onboarding_deposit: '0',
          onboarding_funding_account: '',
          onboarding_summary_digest: '',
          issuance_fee_discount: '0.000000000000000000',
          verification_fee_discount: '0.000000000000000000',
          vua_reward_rate: null,
        }
        const r: AcRow = {
          seq: this.seq++,
          id: st.id,
          genesis: false,
          createdHeight: h,
          states: new Tl(h, st),
          end: null,
        }
        this.ac.set(st.id, r)
        acTouched.add(r)
        this.acItem(ctx, ev, r, null, st, null)
        this.addId(ctx, ev, st, touched, MSG_OF[ev.type])
        if (root) this.rootItem(ctx, ev, st.schema_id, [...this.rootsOf(st.schema_id, h), st.id], MSG_OF[ev.type])
        return
      }
      case 'ac/renew_onboarding': {
        const r = this.ac.get(a.accreditation_id) as AcRow
        const before = r.states.last
        const after: AcState = {
          ...before,
          onboarding_state: 'PENDING',
          onboarding_last_state_change: now(),
          onboarding_fees: coinAmount(a.onboarding_fees),
          onboarding_deposit: coinAmount(a.onboarding_deposit),
          onboarding_funding_account: a.onboarding_funding_account ?? '',
        }
        r.states.set(h, after)
        this.acItem(ctx, ev, r, before, after, null)
        return
      }
      case 'ac/validate_onboarding': {
        const m = this.msgOf(ctx, ev)
        const r = this.ac.get(a.accreditation_id) as AcRow
        const before = r.states.last
        const first = before.effective_from === null
        const after: AcState = {
          ...before,
          onboarding_state: 'VALIDATED',
          onboarding_last_state_change: now(),
          effective_from: wholeSecond(a.effective_from),
          effective_until: a.effective_until === undefined ? null : wholeSecond(a.effective_until),
          onboarding_exp: a.onboarding_exp === undefined ? null : wholeSecond(a.onboarding_exp),
          onboarding_fees: '0',
          onboarding_deposit: '0',
          onboarding_funding_account: '',
          onboarding_summary_digest: m.onboarding_summary_digest
            ? String(m.onboarding_summary_digest)
            : before.onboarding_summary_digest,
          ...(first
            ? {
                validation_fees: String(m.validation_fees ?? '0'),
                issuance_fees: String(m.issuance_fees ?? '0'),
                verification_fees: String(m.verification_fees ?? '0'),
                issuance_fee_discount: String(m.issuance_fee_discount ?? '0.000000000000000000'),
                verification_fee_discount: String(m.verification_fee_discount ?? '0.000000000000000000'),
              }
            : {}),
        }
        r.states.set(h, after)
        acTouched.add(r)
        this.acItem(ctx, ev, r, before, after, null)
        return
      }
      case 'ac/withdraw_onboarding_request': {
        const r = this.ac.get(a.accreditation_id) as AcRow
        const before = r.states.last
        if (a.outcome === 'validated') {
          const after: AcState = {
            ...before,
            onboarding_state: 'VALIDATED',
            onboarding_last_state_change: now(),
            onboarding_fees: '0',
            onboarding_deposit: '0',
            onboarding_funding_account: '',
          }
          r.states.set(h, after)
          this.acItem(ctx, ev, r, before, after, null)
          return
        }
        const withdrawn = before.effective_from === null
        const end = this.endAc(
          ctx,
          r,
          withdrawn ? 'WITHDRAWN' : 'EXPIRED',
          withdrawn ? ctx.b.time : (before.effective_until as string)
        )
        const it = this.acItem(ctx, ev, r, before, before, null)
        Object.assign(it.changes, this.markerChanges(end))
        it.optional = [...it.optional, 'swept_height']
        it.previous = {
          deleted: false,
          deleted_at: null,
          deleted_height: null,
          end_reason: null,
          deleted_tx_hash: null,
        }
        this.removeId(ctx, ev, before, touched, MSG_OF[ev.type])
        return
      }
      case 'ac/set_accreditation_effective_until': {
        const r = this.ac.get(a.accreditation_id) as AcRow
        const before = r.states.last
        const after: AcState = { ...before, effective_until: wholeSecond(a.effective_until) }
        r.states.set(h, after)
        acTouched.add(r)
        this.acItem(ctx, ev, r, before, after, null)
        return
      }
      case 'ac/revoke_accreditation': {
        const r = this.ac.get(a.accreditation_id) as AcRow
        const before = r.states.last
        const slash = ctx.slashed.has(key3(a.vs_id, a.schema_id, a.role))
        const end = this.endAc(ctx, r, slash ? 'SLASHED' : 'REVOKED', ctx.b.time)
        const it = this.acItem(
          ctx,
          ev,
          r,
          before,
          before,
          slash ? 'MsgSlashParticipationTrustDeposit' : 'MsgRevokeAccreditation'
        )
        Object.assign(it.changes, this.markerChanges(end))
        it.optional = [...it.optional, 'swept_height']
        it.previous = {
          deleted: false,
          deleted_at: null,
          deleted_height: null,
          end_reason: null,
          deleted_tx_hash: null,
        }
        this.removeId(ctx, ev, before, touched, it.msg)
        if (before.role === 'ECOSYSTEM')
          this.rootItem(
            ctx,
            ev,
            before.schema_id,
            this.rootsOf(before.schema_id, h).filter((x) => x !== before.id),
            it.msg
          )
        return
      }
      case 'ac/expire_accreditation': {
        const r = this.ac.get(a.accreditation_id) as AcRow
        const before = r.states.last
        if (r.end === null) this.endAc(ctx, r, 'EXPIRED', before.effective_until as string)
        const end = r.end as End
        const it = this.acItem(ctx, ev, r, before, before, null)
        it.msg = null
        if (end.skipped) {
          end.laterSweepAt = h
          it.changes = {}
          it.previous = {}
        } else {
          const carried = end.carried
          end.swept = h
          const names = this.sweeps.get(h) ?? []
          names.push(r.id)
          this.sweeps.set(h, names)
          it.changes = carried ? { swept_height: String(h) } : { ...this.markerChanges(end), swept_height: String(h) }
          it.previous = null
        }
        this.removeId(ctx, ev, before, touched, null)
        if (before.role === 'ECOSYSTEM')
          this.rootItem(
            ctx,
            ev,
            before.schema_id,
            this.rootsOf(before.schema_id, h).filter((x) => x !== before.id),
            null
          )
        return
      }
      case 'ac/expire_accreditation_skipped': {
        const r = this.ac.get(a.accreditation_id) as AcRow
        const before = r.states.last
        if (r.end === null) this.endAc(ctx, r, 'EXPIRED', before.effective_until as string)
        const end = r.end as End
        end.skipped = true
        const it = this.acItem(ctx, ev, r, before, before, null)
        it.msg = null
        it.changes = { ...this.markerChanges(end), swept_height: null }
        it.previous = null
        return
      }
      case 'ac/trigger_resolver': {
        const it = this.eventItem(ctx, ev, 'VERIFIABLE_SERVICE', a.vs_id)
        it.msg = 'MsgTriggerResolver'
        it.changes = {}
        it.optional = []
        const ac = a.accreditation_id ? this.ac.get(a.accreditation_id) : undefined
        it.vs_ids = [a.vs_id, ...(ac && ac.states.last.vs_id !== a.vs_id ? [ac.states.last.vs_id] : [])]
        this.items.push(it)
        return
      }
      case 'td/mint_trust_units': {
        const { row } = this.deposit(ctx, a.vs_id, a.schema_id, a.role)
        const l = row.ledger.last
        row.ledger.set(h, { ...l, tu: l.tu + dec(a.minted_tu), fiat: l.fiat + dec(a.minted_fiat) })
        return
      }
      case 'ac/set_participation_exclusion': {
        const excluded = a.excluded === 'true'
        if (excluded) {
          const { row } = this.deposit(ctx, a.vs_id, a.schema_id, a.role)
          row.ledger.set(h, { ...row.ledger.last, excluded: true })
        } else {
          const row = this.ptd.find(
            (r) => r.vs === a.vs_id && r.schema === a.schema_id && r.role === a.role && r.end === null
          )
          if (row) {
            row.ledger.set(h, { ...row.ledger.last, excluded: false })
            if (!touched.has(row)) touched.set(row, null)
          }
        }
        return
      }
      case 'ac/slash_participation_trust_deposit': {
        ctx.slashed.add(key3(a.vs_id, a.schema_id, a.role))
        const { row } = this.deposit(ctx, a.vs_id, a.schema_id, a.role)
        const l = row.ledger.last
        row.ledger.set(h, {
          tu: l.tu - dec(a.tu_amount),
          fiat: l.fiat - dec(a.slashed_fiat),
          slash: l.slash + dec(a.tu_amount),
          unrepaidFiat: l.unrepaidFiat + dec(a.slashed_fiat),
          count: l.count + 1,
          excluded: l.excluded || a.exclude === 'true',
        })
        return
      }
      case 'td/repay_slash': {
        if (a.vs_id === undefined) return
        const row = this.ptd.find(
          (r) => r.vs === a.vs_id && r.schema === a.schema_id && r.role === a.role && r.end === null
        )
        if (!row) return
        const l = row.ledger.last
        row.ledger.set(h, {
          tu: l.tu + dec(a.debt_tu),
          fiat: l.fiat + dec(a.debt_fiat),
          slash: l.slash - dec(a.debt_tu),
          unrepaidFiat: l.unrepaidFiat - dec(a.debt_fiat),
          count: l.count,
          excluded: l.excluded,
        })
        return
      }
      default:
    }
  }

  // The entries due at the first block of a time, for the synthetic checks
  dueEntries(ns: bigint): AcRow[] {
    return [...this.ac.values()].filter((r) => {
      const st = r.states.last
      return st.onboarding_state === 'VALIDATED' && st.effective_until !== null && parseNs(st.effective_until) <= ns
    })
  }
}

export { D18, NS, renderNs }
