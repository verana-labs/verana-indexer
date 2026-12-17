// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The expected delegation state, the expected ActivityItems of its events and the rows of the fee and failure records,
// built from the recordings by the rules of the spec. No src/ import.
import { loadRecording, paramsAt } from '../m1b/_recording'
import {
  type BlockR,
  type ChainR,
  type Coin,
  chainOf,
  decodeGrantDelegate,
  durationNs,
  durationText,
  type Ev,
  encodeTime,
  jattr,
  messageOfType,
  NS,
  parseCoins,
  parseNs,
  renderNs,
  type TxR,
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
  get values(): T[] {
    return this.xs.map((x) => x.v)
  }
}

export interface Del {
  height: number
  at: string
  reason: 'REVOKED' | 'REPLACED' | 'GENESIS_REMOVED'
  tx_hash: string | null
}

export interface DaRow {
  seq: number
  genesis: boolean
  corporation_id: string
  delegate: string
  msg_types: string[]
  spend_limit: Coin[]
  period: string | null
  // as granted, whole or sub-second; proxied while a period is set
  expiration: string | null
  accepted: Tl<number>
  granted_at: string
  granted_height: number
  del: Del | null
}

export interface FgTerms {
  allowed: string[] | null
  spend_limit: Coin[]
  expiration: string | null
  period: string | null
}

export interface FgRow {
  seq: number
  genesis: boolean
  kind: 'DELEGATE' | 'VS_ACCOUNT' | 'SPONSORSHIP'
  grantor: string
  grantee: string
  msg_types: string[]
  terms: Tl<FgTerms>
  sponsored: string | null
  granted_at: string
  granted_height: number
  del: Del | null
}

export interface SpTerms {
  msg_types: string[]
  spend_limit: Coin[]
  expiration: string | null
  period: string | null
  covers_fees: boolean
  fee_spend_limit: Coin[]
}

export interface SpRow {
  seq: number
  genesis: boolean
  sponsor: string
  sponsored: string
  created: string
  created_height: number
  terms: Tl<SpTerms>
  raised: Tl<{ at: string; height: number } | null>
  del: Del | null
}

export interface SfRow {
  seq: number
  sponsor: string
  sponsored: string
  msg_type: string
  totals: Coin[]
  origin: 'TX' | 'PROPOSAL'
  height: number
  time: string
  tx_hash: string
  msg_index: number
  proposal_id: string | null
  msg: string
  msg_type_url: string
}

export interface FpRow {
  seq: number
  height: number
  time: string
  tx_hash: string
  fee: Coin[]
  fee_payer: string
  payer_corporation_id: string | null
  fee_granter: string
  granter_corporation_id: string | null
  sponsor_corporation_id: string | null
  sponsor_paid: boolean
  grantee: string
  failed: boolean
}

export interface Corp {
  id: string
  policy: string
  sponsor: Tl<string | null>
  active: Tl<number>
  deadline: Tl<string | null>
  created_height: number
}

export interface Item {
  height: number
  origin: 'TX' | 'PROPOSAL' | 'GENESIS'
  tx_hash: string | null
  msg_index: number | null
  proposal_id: string | null
  module: string | null
  type: string | null
  entity_type: string
  entity_key: string
  // the stored fields the item sets, with their values after the item
  changes: Record<string, any>
  // keys of `changes` that may be absent or extra in the response
  optional: string[]
  // values before the item, checked for the keys given (null = none, the key absent from the model is not checked)
  previous: Record<string, any> | null
  // the accounts and corporations the item concerns
  accounts: string[]
  corporations: string[]
  // an unchecked marker for the REPLACED end of a row, which the spec may or may not list as an item
  entriesOf: string[]
}

export const FORBIDDEN_IN_CHANGES = [
  'available_spend',
  'available_fee_spend',
  'allowance_present',
  'allowance',
  'cgf_accepted',
  'delegate_status',
  'fee_grant',
  'expired',
  'elected',
  'active',
  'fee_allowance_present',
  'vs_ids',
  'sponsorship_active',
  'delegate_count',
]

const lower = (s: string): string => s.toLowerCase()
const msgTypes = (v: any): string[] => (Array.isArray(v) ? v.map(String) : [])
const coinsOf = (v: any): Coin[] =>
  (Array.isArray(v) ? v : [])
    .map((c: any) => ({ denom: String(c.denom), amount: String(c.amount) }))
    .filter((c: Coin) => BigInt(c.amount) > 0n)
    .sort((a: Coin, b: Coin) => (a.denom < b.denom ? -1 : 1))
const dur = (v: any): string | null =>
  v === null || v === undefined || v === '' ? null : durationText(durationNs(String(v)))
const timeOrNull = (v: any): string | null => (v === null || v === undefined || v === '' ? null : encodeTime(String(v)))
const zeroId = (v: any): string | null =>
  v === undefined || v === null || String(v) === '0' || v === '' ? null : String(v)
export const sameJson = (a: unknown, b: unknown): boolean => JSON.stringify(a) === JSON.stringify(b)

// FUND-CHECK and the node's List Sponsorships: live, and the period set or no expiration or an expiration after T
export function spActive(terms: SpTerms, timeNs: bigint): boolean {
  if (terms.period !== null || terms.expiration === null) return true
  return parseNs(terms.expiration) > timeNs
}

// The x/feegrant allowance of a genesis entry: its expiration when it has no period
function allowanceExpiry(a: any): bigint | null {
  if (!a) return null
  if (a['@type']?.endsWith('AllowedMsgAllowance')) return allowanceExpiry(a.allowance)
  if (a['@type']?.endsWith('PeriodicAllowance')) return null
  const e = a.expiration
  return e ? parseNs(e) : null
}

export class World {
  readonly chains: ChainR[]
  readonly corps = new Map<string, Corp>()
  readonly corpOfPolicy = new Map<string, string>()
  readonly vsOwner = new Map<string, { corp: string; height: number }>()
  readonly da: DaRow[] = []
  readonly fg: FgRow[] = []
  readonly sp: SpRow[] = []
  readonly sf: SfRow[] = []
  readonly fp: FpRow[] = []
  readonly items: Item[] = []
  // the slot (granter|grantee) flag of the x/feegrant allowance
  readonly slots = new Map<string, Tl<boolean>>()
  // sponsor failure items and others that find their API row by position
  readonly changeHeights = new Set<number>()
  readonly segStarts: number[] = []
  // restart facts the oracle checks
  readonly restart: { height: number; removed: string[]; added: string[]; different: string[] }[] = []
  private seq = 0
  private blockIndex = new Map<number, BlockR>()

  constructor(chains: ChainR[]) {
    this.chains = chains
    chains.forEach((c, i) => {
      for (const b of c.blocks) this.blockIndex.set(b.height, b)
      this.segStarts.push(c.initialHeight)
      this.seed(c, i === 0)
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

  // Corporations and slots

  policyOf(id: string): string | null {
    return this.corps.get(id)?.policy ?? null
  }
  sponsorOf(id: string, h: number): string | null {
    return this.corps.get(id)?.sponsor.at(h) ?? null
  }
  entriesOf(corp: string, h: number): string[] {
    return [...this.vsOwner.entries()]
      .filter(([, o]) => o.corp === corp && o.height <= h)
      .map(([id]) => id)
      .sort((a, b) => Number(a) - Number(b))
  }
  slotKey(granter: string, grantee: string): string {
    return `${lower(granter)}|${lower(grantee)}`
  }
  private setSlot(h: number, granter: string, grantee: string, v: boolean): void {
    const k = this.slotKey(granter, grantee)
    const tl = this.slots.get(k)
    if (tl) tl.set(h, v)
    else this.slots.set(k, new Tl(h, v))
  }

  // Rows at a height

  liveAt(del: Del | null, h: number): boolean {
    return del === null || del.height > h
  }
  daAt(h: number): DaRow[] {
    return this.da.filter((r) => r.granted_height <= h)
  }
  fgAt(h: number): FgRow[] {
    return this.fg.filter((r) => r.granted_height <= h)
  }
  spAt(h: number): SpRow[] {
    return this.sp.filter((r) => r.created_height <= h)
  }
  liveDa(corp: string, delegate: string, h: number): DaRow | undefined {
    return this.daAt(h).find(
      (r) => r.corporation_id === corp && r.delegate === lower(delegate) && this.liveAt(r.del, h)
    )
  }
  // the live row of a key, else the latest deleted one
  daOf(corp: string, delegate: string, h: number): DaRow | undefined {
    const rows = this.daAt(h).filter((r) => r.corporation_id === corp && r.delegate === lower(delegate))
    return rows.find((r) => this.liveAt(r.del, h)) ?? rows[rows.length - 1]
  }
  spOf(sponsor: string, sponsored: string, h: number): SpRow | undefined {
    const rows = this.spAt(h).filter((r) => r.sponsor === sponsor && r.sponsored === sponsored)
    return rows.find((r) => this.liveAt(r.del, h)) ?? rows[rows.length - 1]
  }
  liveFg(grantor: string, grantee: string, h: number): FgRow | undefined {
    return this.fgAt(h).find((r) => r.grantor === grantor && r.grantee === lower(grantee) && this.liveAt(r.del, h))
  }
  delegateCount(corp: string, h: number): number {
    return this.daAt(h).filter((r) => r.corporation_id === corp && this.liveAt(r.del, h)).length
  }
  spActiveAt(row: SpRow, h: number): boolean {
    if (!this.liveAt(row.del, h)) return false
    const terms = row.terms.at(h) as SpTerms
    return this.sponsorOf(row.sponsored, h) === row.sponsor && spActive(terms, this.timeNs(h))
  }
  sponsorshipActive(corp: string, h: number): boolean {
    const sponsor = this.sponsorOf(corp, h)
    if (sponsor === null) return false
    const row = this.spOf(sponsor, corp, h)
    return row !== undefined && this.spActiveAt(row, h)
  }
  // `allowance_present` of a fee grant row (L3643-3651): the slot flag, and no expiration reached when it has no period
  allowancePresent(row: FgRow, h: number): boolean {
    if (!this.liveAt(row.del, h)) return false
    const granter = this.policyOf(row.grantor)
    if (granter === null) return false
    if (this.slots.get(this.slotKey(granter, row.grantee))?.at(h) !== true) return false
    const t = row.terms.at(h) as FgTerms
    if (t.period === null && t.expiration !== null && this.timeNs(h) >= parseNs(t.expiration)) return false
    return true
  }
  // modified: block time of the latest item of an entity at or before h
  lastItemTime(type: string, key: string, h: number): bigint | null {
    let best: bigint | null = null
    for (const it of this.items) {
      if (it.entity_type !== type || it.entity_key !== key || it.height > h) continue
      const t = it.origin === 'GENESIS' ? this.genesisNs(it.height) : this.timeNs(it.height)
      if (best === null || t > best) best = t
    }
    return best
  }
  genesisNs(h: number): bigint {
    const c = this.chains.find((x) => x.initialHeight === h) as ChainR
    return parseNs(c.genesisTime)
  }

  // Seeding from the genesis app_state

  private seed(c: ChainR, first: boolean): void {
    const g = c.appState
    const h = c.initialHeight
    const gt = c.genesisTime
    const gtNs = parseNs(gt)
    const rec = { height: h, removed: [] as string[], added: [] as string[], different: [] as string[] }
    this.restart.push(rec)

    for (const v of g.vs?.verifiable_services ?? []) {
      if (!this.vsOwner.has(String(v.id))) this.vsOwner.set(String(v.id), { corp: String(v.corporation_id), height: h })
    }
    for (const e of g.co?.corporations ?? []) {
      const id = String(e.id)
      const sponsor = zeroId(e.sponsor_corporation_id)
      const dl = e.acceptance_deadline ? encodeTime(e.acceptance_deadline) : null
      const known = this.corps.get(id)
      if (known) {
        if (known.sponsor.last !== sponsor) known.sponsor.set(h, sponsor)
        if (known.active.last !== Number(e.active_version)) known.active.set(h, Number(e.active_version))
        if (known.deadline.last !== dl) known.deadline.set(h, dl)
        continue
      }
      this.corps.set(id, {
        id,
        policy: lower(e.policy_address),
        sponsor: new Tl(h, sponsor),
        active: new Tl(h, Number(e.active_version)),
        deadline: new Tl(h, dl),
        created_height: h,
      })
      this.corpOfPolicy.set(lower(e.policy_address), id)
    }

    const de = g.de ?? {}
    // delegate authorizations
    const seenDa = new Set<string>()
    for (const e of de.delegate_authorizations ?? []) {
      const key = `${e.corporation_id}/${lower(e.delegate)}`
      seenDa.add(key)
      const row: DaRow = {
        seq: this.seq++,
        genesis: true,
        corporation_id: String(e.corporation_id),
        delegate: lower(e.delegate),
        msg_types: msgTypes(e.msg_types),
        spend_limit: coinsOf(e.spend_limit),
        period: dur(e.period),
        expiration: timeOrNull(e.expiration),
        accepted: new Tl(h, Number(e.accepted_cgf_version ?? 0)),
        granted_at: gt,
        granted_height: h,
        del: null,
      }
      const live = this.da.find(
        (r) => r.corporation_id === row.corporation_id && r.delegate === row.delegate && r.del === null
      )
      if (live) {
        const same =
          sameJson(live.msg_types, row.msg_types) &&
          sameJson(live.spend_limit, row.spend_limit) &&
          live.period === row.period &&
          (row.period !== null || live.expiration === row.expiration) &&
          live.accepted.last === row.accepted.last
        if (same) continue
        rec.different.push(`DA ${key}`)
        continue
      }
      rec.added.push(`DA ${key}`)
      this.da.push(row)
      this.genesisItem(
        'DELEGATE_AUTHORIZATION',
        key,
        h,
        this.daChanges(row, h),
        ['expiration', 'id'],
        [row.delegate],
        [row.corporation_id]
      )
    }
    if (!first) {
      for (const r of this.da) {
        if (r.del === null && !seenDa.has(`${r.corporation_id}/${r.delegate}`)) {
          r.del = { height: h, at: gt, reason: 'GENESIS_REMOVED', tx_hash: null }
          rec.removed.push(`DA ${r.corporation_id}/${r.delegate}`)
          this.items.push(
            this.deleteItem(
              'DELEGATE_AUTHORIZATION',
              `${r.corporation_id}/${r.delegate}`,
              h,
              r.del,
              null,
              null,
              'GENESIS',
              null,
              [r.delegate],
              [r.corporation_id]
            )
          )
        }
      }
    }

    // fee grants
    const daKeys = new Set(
      (de.delegate_authorizations ?? []).map((e: any) => `${e.corporation_id}/${lower(e.delegate)}`)
    )
    const seenFg = new Set<string>()
    const td = paramsAt(loadRecording(c.path), 'td', h).params
    const urls: string[] = (td.max_gas_per_msg_type ?? []).map((x: any) => x.msg_type_url)
    for (const e of de.fee_grants ?? []) {
      const key = `${e.grantor_corporation_id}/${lower(e.grantee)}`
      // the node does not import a grant with no period whose expiration is not after the genesis time
      const exp = timeOrNull(e.expiration)
      const period = dur(e.period)
      if (period === null && exp !== null && parseNs(exp) <= gtNs) continue
      seenFg.add(key)
      const terms: FgTerms = { allowed: null, spend_limit: coinsOf(e.spend_limit), expiration: exp, period }
      const row: FgRow = {
        seq: this.seq++,
        genesis: true,
        kind: daKeys.has(key) ? 'DELEGATE' : 'VS_ACCOUNT',
        grantor: String(e.grantor_corporation_id),
        grantee: lower(e.grantee),
        msg_types: msgTypes(e.msg_types),
        terms: new Tl(h, terms),
        sponsored: null,
        granted_at: gt,
        granted_height: h,
        del: null,
      }
      if (this.seedFg(row, rec, key, first)) continue
    }
    // sponsorships
    const seenSp = new Set<string>()
    for (const e of de.sponsorships ?? []) {
      const sponsor = String(e.sponsor_corporation_id)
      const sponsored = String(e.sponsored_corporation_id)
      const key = `${sponsor}/${sponsored}`
      seenSp.add(key)
      const terms: SpTerms = {
        msg_types: msgTypes(e.msg_types),
        spend_limit: coinsOf(e.spend_limit),
        expiration: timeOrNull(e.expiration),
        period: dur(e.period),
        covers_fees: e.covers_fees === true,
        fee_spend_limit: e.covers_fees === true ? coinsOf(e.fee_spend_limit) : [],
      }
      const live = this.sp.find((r) => r.sponsor === sponsor && r.sponsored === sponsored && r.del === null)
      const created = encodeTime(e.created)
      if (live) {
        const t = live.terms.last
        const same =
          sameJson(t.msg_types, terms.msg_types) &&
          sameJson(t.spend_limit, terms.spend_limit) &&
          t.period === terms.period &&
          (terms.period !== null || t.expiration === terms.expiration) &&
          t.covers_fees === terms.covers_fees &&
          sameJson(t.fee_spend_limit, terms.fee_spend_limit) &&
          live.created === created
        if (!same) rec.different.push(`SP ${key}`)
      } else {
        rec.added.push(`SP ${key}`)
        const row: SpRow = {
          seq: this.seq++,
          genesis: true,
          sponsor,
          sponsored,
          created,
          created_height: h,
          terms: new Tl(h, terms),
          raised: new Tl<{ at: string; height: number } | null>(h, null),
          del: null,
        }
        this.sp.push(row)
        this.genesisItem(
          'SPONSORSHIP',
          key,
          h,
          this.spChanges(sponsor, sponsored, terms, created),
          ['id'],
          [],
          [sponsor, sponsored]
        )
      }
      if (terms.covers_fees) {
        const granteePolicy = this.policyOf(sponsored) as string
        const fkey = `${sponsor}/${granteePolicy}`
        seenFg.add(fkey)
        const ft = this.sponsorshipFg(terms, urls)
        const frow: FgRow = {
          seq: this.seq++,
          genesis: true,
          kind: 'SPONSORSHIP',
          grantor: sponsor,
          grantee: granteePolicy,
          msg_types: [],
          terms: new Tl(h, ft),
          sponsored,
          granted_at: gt,
          granted_height: h,
          del: null,
        }
        this.seedFg(frow, rec, fkey, first)
      }
    }
    if (!first) {
      for (const r of this.sp) {
        if (r.del === null && !seenSp.has(`${r.sponsor}/${r.sponsored}`)) {
          r.del = { height: h, at: gt, reason: 'GENESIS_REMOVED', tx_hash: null }
          rec.removed.push(`SP ${r.sponsor}/${r.sponsored}`)
          this.items.push(
            this.deleteItem(
              'SPONSORSHIP',
              `${r.sponsor}/${r.sponsored}`,
              h,
              r.del,
              null,
              null,
              'GENESIS',
              null,
              [],
              [r.sponsor, r.sponsored]
            )
          )
        }
      }
      for (const r of this.fg) {
        const key = `${r.grantor}/${r.grantee}`
        if (r.del !== null || seenFg.has(key)) continue
        const t = r.terms.last
        // a grant the node leaves out at import stays as it is
        if (t.period === null && t.expiration !== null && parseNs(t.expiration) <= gtNs) continue
        r.del = { height: h, at: gt, reason: 'GENESIS_REMOVED', tx_hash: null }
        rec.removed.push(`FG ${key}`)
        this.items.push(
          this.deleteItem('FEE_GRANT', key, h, r.del, null, null, 'GENESIS', null, [r.grantee], [r.grantor])
        )
      }
    }

    // the x/feegrant allowances
    const present = new Set<string>()
    for (const a of g.feegrant?.allowances ?? []) {
      const exp = allowanceExpiry(a.allowance)
      if (exp !== null && exp <= gtNs) continue
      present.add(this.slotKey(a.granter, a.grantee))
      this.setSlot(h, a.granter, a.grantee, true)
    }
    if (!first) {
      for (const [k, tl] of this.slots) if (!present.has(k) && tl.last) tl.set(h, false)
    }
  }

  private seedFg(row: FgRow, rec: { added: string[]; different: string[] }, key: string, first: boolean): boolean {
    const live = this.fg.find((r) => r.grantor === row.grantor && r.grantee === row.grantee && r.del === null)
    const t = row.terms.last
    if (live) {
      const l = live.terms.last
      const same =
        live.kind === row.kind &&
        sameJson(live.msg_types, row.msg_types) &&
        sameJson(l.spend_limit, t.spend_limit) &&
        l.period === t.period &&
        (t.period !== null || l.expiration === t.expiration)
      if (!same) rec.different.push(`FG ${key}`)
      return true
    }
    void first
    rec.added.push(`FG ${key}`)
    this.fg.push(row)
    this.genesisItem(
      'FEE_GRANT',
      key,
      row.granted_height,
      this.fgChanges(row, row.granted_height),
      ['id', 'kind'],
      [row.grantee],
      [row.grantor]
    )
    return false
  }

  // The FeeGrant terms of a sponsorship that covers fees (table of L3626)
  sponsorshipFg(t: SpTerms, urls: string[]): FgTerms {
    const withPeriod = t.fee_spend_limit.length > 0 && t.period !== null
    return {
      allowed: urls,
      spend_limit: t.fee_spend_limit,
      period: withPeriod ? t.period : null,
      expiration: withPeriod ? t.expiration : t.period === null ? t.expiration : null,
    }
  }

  // Items

  private base(entity_type: string, entity_key: string, height: number): Item {
    return {
      height,
      origin: 'GENESIS',
      tx_hash: null,
      msg_index: null,
      proposal_id: null,
      module: null,
      type: null,
      entity_type,
      entity_key,
      changes: {},
      optional: [],
      previous: {},
      accounts: [],
      corporations: [],
      entriesOf: [],
    }
  }

  private genesisItem(
    type: string,
    key: string,
    h: number,
    changes: Record<string, any>,
    optional: string[],
    accounts: string[],
    corporations: string[]
  ): void {
    this.changeHeights.add(h)
    this.items.push({ ...this.base(type, key, h), changes, optional, accounts, corporations })
  }

  deleteItem(
    type: string,
    key: string,
    h: number,
    del: Del,
    ctx: BatchCtx | null,
    ev: Ev | null,
    kind: 'EVENT' | 'GENESIS',
    _x: null,
    accounts: string[],
    corporations: string[]
  ): Item {
    this.changeHeights.add(h)
    const it = kind === 'GENESIS' ? this.base(type, key, h) : this.eventItem(ctx as BatchCtx, ev as Ev, type, key)
    return {
      ...it,
      changes: {
        deleted: true,
        deleted_at: del.at,
        deleted_height: String(del.height),
        end_reason: del.reason,
        deleted_tx_hash: del.tx_hash,
      },
      optional: ['swept_height'],
      previous: null,
      accounts,
      corporations,
    }
  }

  private eventItem(ctx: BatchCtx, ev: Ev, entity_type: string, entity_key: string): Item {
    this.changeHeights.add(ctx.b.height)
    return {
      ...this.base(entity_type, entity_key, ctx.b.height),
      origin: ctx.proposal ? 'PROPOSAL' : 'TX',
      tx_hash: ctx.tx.hash,
      msg_index: ctx.msgIndex,
      proposal_id: ctx.proposal,
      module: ev.module ?? 'feegrant',
      type: ev.type,
    }
  }

  // Stored fields of rows as the items and the responses carry them

  daChanges(r: DaRow, h: number): Record<string, any> {
    const v = r.accepted.at(h) ?? 0
    return {
      corporation_id: r.corporation_id,
      delegate: r.delegate,
      msg_types: r.msg_types,
      spend_limit: r.spend_limit,
      period: r.period,
      expiration: r.expiration,
      accepted_cgf_version: v === 0 ? null : v,
    }
  }

  fgChanges(r: FgRow, h: number): Record<string, any> {
    const t = r.terms.at(h) as FgTerms
    return {
      kind: r.kind,
      grantor_corporation_id: r.grantor,
      grantee: r.grantee,
      msg_types: r.msg_types,
      spend_limit: t.spend_limit,
      expiration: t.expiration,
      period: t.period,
      ...(r.kind === 'SPONSORSHIP' ? { allowed_msg_type_urls: t.allowed } : {}),
    }
  }

  spChanges(sponsor: string, sponsored: string, t: SpTerms, created: string): Record<string, any> {
    return {
      sponsor_corporation_id: sponsor,
      sponsored_corporation_id: sponsored,
      msg_types: t.msg_types,
      spend_limit: t.spend_limit,
      expiration: t.expiration,
      period: t.period,
      covers_fees: t.covers_fees,
      fee_spend_limit: t.fee_spend_limit,
      created,
    }
  }

  // Blocks

  private block(c: ChainR, b: BlockR): void {
    for (const tx of b.txs) this.tx(c, b, tx)
  }

  private tx(c: ChainR, b: BlockR, tx: TxR): void {
    // the fee payment is read from the state before the transaction (L3787)
    const before = this.sponsorBefore(b, tx)
    const groups = new Map<number | null, Ev[]>()
    for (const ev of tx.events) {
      const list = groups.get(ev.msgIndex) ?? []
      list.push(ev)
      groups.set(ev.msgIndex, list)
    }
    for (const ev of groups.get(null) ?? []) {
      if (ev.type === 'set_feegrant') this.setSlot(b.height, ev.attrs.granter, ev.attrs.grantee, true)
      if (ev.type === 'revoke_feegrant') this.setSlot(b.height, ev.attrs.granter, ev.attrs.grantee, false)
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
      }
      for (const [i, ev] of evs.entries()) this.event(ctx, ev, i)
    }
    this.feePayment(b, tx, before)
  }

  private sponsorBefore(b: BlockR, tx: TxR): string | null {
    const granter = tx.fee.granter
    if (!granter) return null
    const corp = this.corpOfPolicy.get(lower(granter))
    if (!corp) return null
    const sponsor = this.corps.get(corp)?.sponsor.last ?? null
    if (sponsor === null) return null
    const row = this.sp.find((r) => r.sponsor === sponsor && r.sponsored === corp && r.del === null)
    if (!row) return null
    const t = row.terms.last
    return t.covers_fees && spActive(t, b.ns) ? sponsor : null
  }

  private feePayment(b: BlockR, tx: TxR, sponsor: string | null): void {
    const granter = tx.fee.granter
    const feeEv = tx.events.find((e) => e.type === 'tx' && e.attrs.fee !== undefined)
    if (!granter || !feeEv) return
    const payer = feeEv.attrs.fee_payer
    const corpOf = (a: string): string | null => this.corpOfPolicy.get(lower(a)) ?? null
    this.fp.push({
      seq: this.seq++,
      height: b.height,
      time: b.time,
      tx_hash: tx.hash,
      fee: parseCoins(feeEv.attrs.fee),
      fee_payer: lower(payer),
      payer_corporation_id: corpOf(payer),
      fee_granter: lower(granter),
      granter_corporation_id: corpOf(granter),
      sponsor_corporation_id: sponsor,
      sponsor_paid: sponsor !== null && lower(payer) === this.policyOf(sponsor),
      grantee: lower(tx.fee.payer || (tx.signer as string)),
      failed: tx.code !== 0,
    })
  }

  private msgOf(ctx: BatchCtx, ev: Ev): any {
    if (ev.attrs.msg !== undefined) return JSON.parse(ev.attrs.msg)
    const m = ctx.tx.msgs[ctx.msgIndex]
    if (m?.url === '/verana.de.v1.MsgGrantDelegateAuthorization') return decodeGrantDelegate(m.value)
    throw new Error(`no message for ${ev.type} at ${ctx.b.height}`)
  }

  private event(ctx: BatchCtx, ev: Ev, i: number): void {
    const a = ev.attrs
    const h = ctx.b.height
    const key = `${ev.module ?? 'sdk'}/${ev.type}`
    switch (key) {
      case 'sdk/set_feegrant':
        this.setSlot(h, a.granter, a.grantee, true)
        return
      case 'sdk/revoke_feegrant':
        this.setSlot(h, a.granter, a.grantee, false)
        return
      case 'co/create_corporation': {
        const id = a.corporation_id
        this.corps.set(id, {
          id,
          policy: lower(a.policy_address),
          sponsor: new Tl(h, null),
          active: new Tl(h, 1),
          deadline: new Tl<string | null>(h, null),
          created_height: h,
        })
        this.corpOfPolicy.set(lower(a.policy_address), id)
        this.vsOwner.set(a.vs_id, { corp: id, height: h })
        return
      }
      case 'vs/register_verifiable_service':
        this.vsOwner.set(a.vs_id, { corp: a.corporation_id, height: h })
        return
      case 'gf/increase_active_governance_framework_version': {
        if (a.network !== undefined || a.ecosystem_id !== undefined) return
        const corp = this.corps.get(a.corporation_id)
        if (!corp) return
        corp.active.set(h, Number(a.version))
        corp.deadline.set(h, a.acceptance_deadline ? encodeTime(a.acceptance_deadline) : null)
        return
      }
      case 'co/set_sponsor': {
        const msg = this.msgOf(ctx, ev)
        const corp = this.corps.get(a.corporation_id) as Corp
        const prev = corp.sponsor.last
        const next = zeroId(msg.sponsor_corporation_id)
        corp.sponsor.set(h, next)
        this.items.push({
          ...this.eventItem(ctx, ev, 'CORPORATION', a.corporation_id),
          changes: { sponsor_corporation_id: next },
          optional: ['modified'],
          previous: { sponsor_corporation_id: prev },
          corporations: [a.corporation_id],
        })
        return
      }
      case 'de/grant_delegate_authorization':
        this.grantDa(ctx, ev)
        return
      case 'de/revoke_delegate_authorization': {
        const row = this.liveDa(a.corporation_id, a.delegate, h) as DaRow
        row.del = this.del(ctx, 'REVOKED')
        this.items.push(
          this.deleteItem(
            'DELEGATE_AUTHORIZATION',
            `${row.corporation_id}/${row.delegate}`,
            h,
            row.del,
            ctx,
            ev,
            'EVENT',
            null,
            [row.delegate],
            [row.corporation_id]
          )
        )
        return
      }
      case 'gf/accept_corporation_governance_framework': {
        const row = this.liveDa(a.corporation_id, a.signer, h)
        if (!row) return
        const prev = row.accepted.last
        row.accepted.set(h, Number(a.version))
        this.items.push({
          ...this.eventItem(ctx, ev, 'DELEGATE_AUTHORIZATION', `${row.corporation_id}/${row.delegate}`),
          changes: { accepted_cgf_version: Number(a.version) === 0 ? null : Number(a.version) },
          optional: ['modified'],
          previous: { accepted_cgf_version: prev === 0 ? null : prev },
          accounts: [row.delegate],
          corporations: [row.corporation_id],
        })
        return
      }
      case 'de/grant_fee_allowance':
        this.grantFg(ctx, ev, i)
        return
      case 'de/revoke_fee_allowance': {
        const row = this.liveFg(a.grantor_corporation_id, a.grantee, h) as FgRow
        row.del = this.del(ctx, 'REVOKED')
        this.items.push(
          this.deleteItem(
            'FEE_GRANT',
            `${row.grantor}/${row.grantee}`,
            h,
            row.del,
            ctx,
            ev,
            'EVENT',
            null,
            [row.grantee],
            [row.grantor]
          )
        )
        return
      }
      case 'de/set_vs_account_authorization':
      case 'de/revoke_vs_account_authorization':
        this.items.push({
          ...this.eventItem(ctx, ev, 'VERIFIABLE_SERVICE', a.vs_id),
          changes: {},
          optional: ['modified'],
          previous: null,
          corporations: [this.vsOwner.get(a.vs_id)?.corp ?? this.ownerLater(ctx, a.vs_id)],
        })
        return
      case 'de/grant_sponsorship':
        this.grantSp(ctx, ev)
        return
      case 'de/revoke_sponsorship':
        this.revokeSp(ctx, ev)
        return
      case 'de/sponsor_could_not_pay': {
        const { msg, url } = messageOfType(a.msg_type)
        const row: SfRow = {
          seq: this.seq++,
          sponsor: a.sponsor_corporation_id,
          sponsored: a.sponsored_corporation_id,
          msg_type: a.msg_type,
          totals: parseCoins(a.totals),
          origin: ctx.proposal ? 'PROPOSAL' : 'TX',
          height: h,
          time: ctx.b.time,
          tx_hash: ctx.tx.hash,
          msg_index: ctx.msgIndex,
          proposal_id: ctx.proposal,
          msg,
          msg_type_url: url,
        }
        this.sf.push(row)
        this.items.push({
          ...this.eventItem(ctx, ev, 'SPONSOR_FAILURE', '?'),
          changes: {
            sponsor_corporation_id: row.sponsor,
            sponsored_corporation_id: row.sponsored,
            msg_type: row.msg_type,
            totals: row.totals,
            origin: row.origin,
            height: String(row.height),
            time: row.time,
            tx_hash: row.tx_hash,
            msg_index: row.msg_index,
            proposal_id: row.proposal_id,
            msg: row.msg,
            msg_type_url: row.msg_type_url,
          },
          optional: ['id'],
          previous: {},
          corporations: [row.sponsor, row.sponsored],
        })
        return
      }
      default:
    }
  }

  // The owner of an entry the batch creates after the event that names it (QRY-6: the owners of the entry)
  private ownerLater(ctx: BatchCtx, vsId: string): string {
    for (const e of ctx.evs) {
      if (e.module === 'co' && e.type === 'create_corporation' && e.attrs.vs_id === vsId) return e.attrs.corporation_id
      if (e.module === 'vs' && e.type === 'register_verifiable_service' && e.attrs.vs_id === vsId)
        return e.attrs.corporation_id
    }
    throw new Error(`no owner of the verifiable service ${vsId}`)
  }

  private del(ctx: BatchCtx, reason: Del['reason']): Del {
    return { height: ctx.b.height, at: ctx.b.time, reason, tx_hash: ctx.tx.hash }
  }

  private grantDa(ctx: BatchCtx, ev: Ev): void {
    const a = ev.attrs
    const h = ctx.b.height
    const m = this.msgOf(ctx, ev)
    const spend = coinsOf(m.authz_spend_limit)
    const live = this.liveDa(a.corporation_id, a.delegate, h)
    const carried = live ? (live.accepted.last as number) : 0
    if (live) live.del = this.del(ctx, 'REPLACED')
    const row: DaRow = {
      seq: this.seq++,
      genesis: false,
      corporation_id: a.corporation_id,
      delegate: lower(a.delegate),
      msg_types: msgTypes(m.msg_types),
      spend_limit: spend,
      period: spend.length > 0 ? dur(m.authz_spend_limit_period) : null,
      expiration: timeOrNull(m.expiration),
      accepted: new Tl(h, carried),
      granted_at: ctx.b.time,
      granted_height: h,
      del: null,
    }
    this.da.push(row)
    this.items.push({
      ...this.eventItem(ctx, ev, 'DELEGATE_AUTHORIZATION', `${row.corporation_id}/${row.delegate}`),
      changes: this.daChanges(row, h),
      optional: ['id', 'modified', 'expiration'],
      previous: {},
      accounts: [row.delegate],
      corporations: [row.corporation_id],
    })
  }

  private grantFg(ctx: BatchCtx, ev: Ev, i: number): void {
    const a = ev.attrs
    const h = ctx.b.height
    const grantee = lower(a.grantee)
    const live = this.liveFg(a.grantor_corporation_id, grantee, h)
    let kind: FgRow['kind'] | undefined = live?.kind
    let daMsg: any = null
    for (const next of ctx.evs.slice(i + 1)) {
      const k = `${next.module}/${next.type}`
      if (k === 'de/grant_delegate_authorization') {
        kind ??= 'DELEGATE'
        daMsg = this.msgOf(ctx, next)
        break
      }
      if (k === 'de/set_vs_account_authorization' || k === 'de/revoke_vs_account_authorization') {
        kind ??= 'VS_ACCOUNT'
        break
      }
    }
    kind ??= 'VS_ACCOUNT'
    if (live) live.del = this.del(ctx, 'REPLACED')
    const periodSecs = a.period === undefined ? null : durationText(BigInt(a.period) * NS)
    let expiration: string | null = a.expiration === undefined ? null : encodeTime(a.expiration)
    if (kind === 'DELEGATE' && daMsg) expiration = timeOrNull(daMsg.expiration)
    if (kind === 'VS_ACCOUNT' && a.expiration !== undefined && a.period !== undefined)
      expiration = renderNs(ctx.b.ns + BigInt(a.period) * NS)
    const row: FgRow = {
      seq: this.seq++,
      genesis: false,
      kind,
      grantor: a.grantor_corporation_id,
      grantee,
      msg_types: a.msg_types ? a.msg_types.split(',') : [],
      terms: new Tl(h, { allowed: null, spend_limit: parseCoins(a.spend_limit), expiration, period: periodSecs }),
      sponsored: null,
      granted_at: ctx.b.time,
      granted_height: h,
      del: null,
    }
    this.fg.push(row)
    this.items.push({
      ...this.eventItem(ctx, ev, 'FEE_GRANT', `${row.grantor}/${row.grantee}`),
      changes: this.fgChanges(row, h),
      optional: ['id', 'modified', 'expiration', 'kind'],
      previous: {},
      accounts: [grantee],
      corporations: [row.grantor],
    })
  }

  private tdUrls(ctx: BatchCtx): string[] {
    const td = paramsAt(loadRecording(ctx.c.path), 'td', ctx.b.height).params
    return (td.max_gas_per_msg_type ?? []).map((x: any) => x.msg_type_url)
  }

  private grantSp(ctx: BatchCtx, ev: Ev): void {
    const a = ev.attrs
    const h = ctx.b.height
    const m = this.msgOf(ctx, ev)
    const covers = m.covers_fees === true
    const terms: SpTerms = {
      msg_types: msgTypes(m.msg_types),
      spend_limit: coinsOf(m.spend_limit),
      expiration: timeOrNull(m.expiration),
      period: dur(m.period),
      covers_fees: covers,
      fee_spend_limit: covers ? coinsOf(m.fee_spend_limit) : [],
    }
    const live = this.sp.find(
      (r) => r.sponsor === a.sponsor_corporation_id && r.sponsored === a.sponsored_corporation_id && r.del === null
    )
    const raise = a.now === undefined
    let row: SpRow
    let changes: Record<string, any>
    let previous: Record<string, any>
    if (raise) {
      if (!live) throw new Error(`raise of an unknown sponsorship at ${h}`)
      row = live
      const before = live.terms.last
      live.terms.set(h, terms)
      live.raised.set(h, { at: ctx.b.time, height: h })
      changes = {}
      previous = {}
      for (const k of Object.keys(terms) as (keyof SpTerms)[]) {
        if (!sameJson(before[k], terms[k])) {
          changes[k] = terms[k]
          previous[k] = before[k]
        }
      }
    } else {
      row = {
        seq: this.seq++,
        genesis: false,
        sponsor: a.sponsor_corporation_id,
        sponsored: a.sponsored_corporation_id,
        created: ctx.b.time,
        created_height: h,
        terms: new Tl(h, terms),
        raised: new Tl<{ at: string; height: number } | null>(h, null),
        del: null,
      }
      this.sp.push(row)
      changes = this.spChanges(row.sponsor, row.sponsored, terms, row.created)
      previous = {}
    }
    this.items.push({
      ...this.eventItem(ctx, ev, 'SPONSORSHIP', `${row.sponsor}/${row.sponsored}`),
      changes,
      optional: raise ? ['last_raised_at', 'last_raised_height'] : ['id'],
      previous,
      corporations: [row.sponsor, row.sponsored],
    })
    if (!covers) return
    const grantee = this.policyOf(row.sponsored) as string
    const ft = this.sponsorshipFg(terms, this.tdUrls(ctx))
    const existing = this.liveFg(row.sponsor, grantee, h)
    if (existing && existing.kind === 'SPONSORSHIP') {
      const before = existing.terms.last
      existing.terms.set(h, ft)
      const fchanges: Record<string, any> = {}
      const fprev: Record<string, any> = {}
      for (const k of ['allowed', 'spend_limit', 'expiration', 'period'] as const) {
        if (!sameJson(before[k], ft[k])) {
          const name = k === 'allowed' ? 'allowed_msg_type_urls' : k
          fchanges[name] = ft[k]
          fprev[name] = before[k]
        }
      }
      this.items.push({
        ...this.eventItem(ctx, ev, 'FEE_GRANT', `${row.sponsor}/${grantee}`),
        changes: fchanges,
        optional: ['modified'],
        previous: fprev,
        accounts: [grantee],
        corporations: [row.sponsor],
      })
      return
    }
    const frow: FgRow = {
      seq: this.seq++,
      genesis: false,
      kind: 'SPONSORSHIP',
      grantor: row.sponsor,
      grantee,
      msg_types: [],
      terms: new Tl(h, ft),
      sponsored: row.sponsored,
      granted_at: ctx.b.time,
      granted_height: h,
      del: null,
    }
    this.fg.push(frow)
    this.items.push({
      ...this.eventItem(ctx, ev, 'FEE_GRANT', `${row.sponsor}/${grantee}`),
      changes: this.fgChanges(frow, h),
      optional: ['id', 'modified', 'kind'],
      previous: {},
      accounts: [grantee],
      corporations: [row.sponsor],
    })
  }

  private revokeSp(ctx: BatchCtx, ev: Ev): void {
    const a = ev.attrs
    const h = ctx.b.height
    const row = this.sp.find(
      (r) => r.sponsor === a.sponsor_corporation_id && r.sponsored === a.sponsored_corporation_id && r.del === null
    ) as SpRow
    row.del = this.del(ctx, 'REVOKED')
    this.items.push(
      this.deleteItem(
        'SPONSORSHIP',
        `${row.sponsor}/${row.sponsored}`,
        h,
        row.del,
        ctx,
        ev,
        'EVENT',
        null,
        [],
        [row.sponsor, row.sponsored]
      )
    )
    const grantee = this.policyOf(row.sponsored) as string
    const fg = this.liveFg(row.sponsor, grantee, h)
    if (fg && fg.kind === 'SPONSORSHIP') {
      fg.del = this.del(ctx, 'REVOKED')
      this.items.push(
        this.deleteItem(
          'FEE_GRANT',
          `${fg.grantor}/${fg.grantee}`,
          h,
          fg.del,
          ctx,
          ev,
          'EVENT',
          null,
          [fg.grantee],
          [fg.grantor]
        )
      )
    }
    if (a.sponsor_cleared === 'true') {
      const corp = this.corps.get(row.sponsored) as Corp
      const prev = corp.sponsor.last
      corp.sponsor.set(h, null)
      this.items.push({
        ...this.eventItem(ctx, ev, 'CORPORATION', row.sponsored),
        changes: { sponsor_corporation_id: null },
        optional: ['modified'],
        previous: { sponsor_corporation_id: prev },
        corporations: [row.sponsored],
      })
    }
  }
}

export interface BatchCtx {
  c: ChainR
  b: BlockR
  tx: TxR
  msgIndex: number
  proposal: string | null
  evs: Ev[]
}
