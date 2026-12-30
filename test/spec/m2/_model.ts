// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Independent model of the M2 entities, built from the recordings (genesis, events, decoded messages) by the rules
// of the spec. Every state is versioned by height, so a query as of any block can be answered.
import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import {
  addSeconds,
  type BlockM2,
  type ChainM2,
  decMul,
  decOf,
  decText,
  type Ev,
  EXPORT918,
  groupEventName,
  isGroupEvent,
  jattr,
  loadChain,
  parseNs,
  policyJson,
  type RawMsg,
  renderNs,
  SEG1,
  SEG2,
  type TxM2,
} from './_recording'

export interface Coin {
  denom: string
  amount: string
}

export interface VsState {
  id: string
  corporation_id: string
  vid: string
  vs_account: string
  msg_types: string[]
  period: string | null
  spend_limit: Coin[]
  fee_spend_limit: Coin[]
  created: string
  creation_fee: Coin | null
  reserved_vid: string | null
}

export interface CorpState {
  id: string
  policy_address: string
  created: string
  language: string
  vs_id: string
  creation_fee: Coin | null
}

export interface VidRow {
  vid: string
  vs_id: string
  acquired_at: string
  acquired_height: number
  replaced_at: string | null
  replaced_height: number | null
  transition_until: string | null
  seq: number
}

export interface Member {
  address: string
  weight: string
  metadata: string
  added_at: string
}

export interface GroupState {
  group_id: string
  version: number
  total_weight: string
  metadata: string
  created_at: string
  policy: { address: string; version: number; decision_policy: any; metadata: string; created_at: string }
  members: Member[]
}

export interface Tally {
  yes_count: string
  abstain_count: string
  no_count: string
  no_with_veto_count: string
}

export interface ProposalState {
  id: string
  group_policy_address: string
  metadata: string
  proposers: string[]
  submit_time: string
  group_version: number
  group_policy_version: number
  status: string
  final_tally_result: Tally
  voting_period_end: string
  executor_result: string
  messages: any[]
  title: string
  summary: string
  executed_height: number | null
  exec_tx_hash: string | null
  // weights the final tally used, by voter
  used_weights: Record<string, string | null> | null
  // the council proposal this proposal acts on, once known
  council_proposal_id: string | null
  // the block of the last submit, vote, tally, execution, withdrawal or abort
  modified_h: number
  modified_ns: bigint
  // the tx hash that submitted it (for item lookups)
  submit_h: number
}

export interface VoteRow {
  seq: number
  h: number
  proposal_id: string
  voter: string
  option: string
  metadata: string
  submit_time: string
  via_proposal_id: string | null
}

export interface SeatState {
  seq: number
  account: string
  valoper: string
  status: 'SEATED' | 'UNBONDING' | 'UNBONDED'
  jailed: boolean
  tokens: Coin
  added_at: string
  added_height: number
  add_proposal_id: string | null
  removed_at: string | null
  removed_height: number | null
  removal: string | null
  remove_proposal_id: string | null
  unbonded_at: string | null
  unbonded_height: number | null
  consensus: string | null
}

interface Versioned<T> {
  h: number
  v: T
}

const BECH32 = 'qpzry9x8gf2tvdw0s3jn54khce6mua7l'
const GEN = [0x3b6a57b2, 0x26508e6d, 0x1ea119fa, 0x3d4233dd, 0x2a1462b3]

function polymod(values: number[]): number {
  let chk = 1
  for (const v of values) {
    const top = chk >>> 25
    chk = ((chk & 0x1ffffff) << 5) ^ v
    for (let i = 0; i < 5; i++) if ((top >>> i) & 1) chk ^= GEN[i]
  }
  return chk >>> 0
}

const hrpExpand = (hrp: string): number[] => [
  ...[...hrp].map((c) => c.charCodeAt(0) >> 5),
  0,
  ...[...hrp].map((c) => c.charCodeAt(0) & 31),
]

export function bech32Data(text: string): { hrp: string; data: number[] } {
  const pos = text.lastIndexOf('1')
  const hrp = text.slice(0, pos)
  const data = [...text.slice(pos + 1)].map((c) => BECH32.indexOf(c))
  return { hrp, data: data.slice(0, -6) }
}

export function bech32Bytes(text: string): number[] {
  const { data } = bech32Data(text)
  let acc = 0
  let bits = 0
  const out: number[] = []
  for (const v of data) {
    acc = (acc << 5) | v
    bits += 5
    while (bits >= 8) {
      bits -= 8
      out.push((acc >> bits) & 255)
    }
    acc &= (1 << bits) - 1
  }
  return out
}

export function bech32Encode(hrp: string, bytes: number[]): string {
  let acc = 0
  let bits = 0
  const data: number[] = []
  for (const b of bytes) {
    acc = (acc << 8) | b
    bits += 8
    while (bits >= 5) {
      bits -= 5
      data.push((acc >> bits) & 31)
    }
    acc &= (1 << bits) - 1
  }
  if (bits > 0) data.push((acc << (5 - bits)) & 31)
  const mod = polymod([...hrpExpand(hrp), ...data, 0, 0, 0, 0, 0, 0]) ^ 1
  const checksum = Array.from({ length: 6 }, (_, i) => (mod >>> (5 * (5 - i))) & 31)
  return `${hrp}1${[...data, ...checksum].map((d) => BECH32[d]).join('')}`
}

export const valoperOf = (account: string): string => bech32Encode('veranavaloper', bech32Bytes(account))
export const accountOfValoper = (valoper: string): string => bech32Encode('verana', bech32Bytes(valoper))

export function consensusOf(pubkeyB64: string): string {
  const digest = createHash('sha256').update(Buffer.from(pubkeyB64, 'base64')).digest()
  return bech32Encode('veranavalcons', [...digest.subarray(0, 20)])
}

const ZERO_TALLY: Tally = { yes_count: '0', abstain_count: '0', no_count: '0', no_with_veto_count: '0' }
const OPTION_FIELD: Record<string, keyof Tally> = {
  VOTE_OPTION_YES: 'yes_count',
  VOTE_OPTION_ABSTAIN: 'abstain_count',
  VOTE_OPTION_NO: 'no_count',
  VOTE_OPTION_NO_WITH_VETO: 'no_with_veto_count',
}

const sortCoins = (coins: Coin[]): Coin[] => [...coins].sort((a, b) => (a.denom < b.denom ? -1 : 1))
const periodOf = (v: any): string | null => (typeof v === 'string' && v !== '' && !/^0(\.0+)?s$/.test(v) ? v : null)

export class Model {
  corps = new Map<string, Versioned<CorpState>[]>()
  corpOfPolicy = new Map<string, string>()
  vs = new Map<string, Versioned<VsState>[]>()
  rows: VidRow[] = []
  groups = new Map<string, Versioned<GroupState>[]>()
  groupOfPolicy = new Map<string, string>()
  groupOfCorp = new Map<string, string>()
  proposals = new Map<string, Versioned<ProposalState>[]>()
  votes: VoteRow[] = []
  seats: Versioned<SeatState>[][] = []
  gfOfCorp = new Map<string, { gfv: string; gfd: string }>()
  // block time (ns) of the latest M2 item of an entity, by height
  corpItems = new Map<string, { h: number; ns: bigint; time: string }[]>()
  vsItems = new Map<string, { h: number; ns: bigint; time: string }[]>()
  councilAccount = ''
  councilGroup = '1'
  // entities touched by events that later milestones turn into items too
  laterCorps = new Set<string>()
  laterVs = new Set<string>()
  chains: ChainM2[] = []
  private rowSeq = 0
  private voteSeq = 0
  private seatSeq = 0

  static build(paths: string[]): Model {
    const m = new Model()
    for (const p of paths) {
      const c = loadChain(p)
      m.chains.push(c)
      if (m.chains.length === 1) m.seed(c)
      for (const b of c.blocks) m.block(b)
    }
    return m
  }

  // Lookups

  private at<T>(list: Versioned<T>[] | undefined, h: number): T | null {
    if (!list) return null
    let found: T | null = null
    for (const e of list) {
      if (e.h > h) break
      found = e.v
    }
    return found
  }

  private put<T>(map: Map<string, Versioned<T>[]>, key: string, h: number, v: T): void {
    const list = map.get(key) ?? []
    const last = list[list.length - 1]
    if (last && last.h === h) last.v = v
    else list.push({ h, v })
    map.set(key, list)
  }

  corpAt(id: string, h: number): CorpState | null {
    return this.at(this.corps.get(id), h)
  }
  vsAt(id: string, h: number): VsState | null {
    return this.at(this.vs.get(id), h)
  }
  groupAt(id: string, h: number): GroupState | null {
    return this.at(this.groups.get(id), h)
  }
  proposalAt(id: string, h: number): ProposalState | null {
    return this.at(this.proposals.get(id), h)
  }
  corpIds(h: number): string[] {
    return [...this.corps.keys()].filter((id) => this.corpAt(id, h)).sort((a, b) => Number(a) - Number(b))
  }
  vsIds(h: number): string[] {
    return [...this.vs.keys()].filter((id) => this.vsAt(id, h)).sort((a, b) => Number(a) - Number(b))
  }
  proposalIds(h: number): string[] {
    return [...this.proposals.keys()].filter((id) => this.proposalAt(id, h)).sort((a, b) => Number(a) - Number(b))
  }
  seatsAt(h: number): SeatState[] {
    return this.seats.map((l) => this.at(l, h)).filter((s): s is SeatState => s !== null)
  }
  votesAt(h: number): VoteRow[] {
    return this.votes.filter((v) => v.h <= h)
  }

  timeNs(h: number): bigint {
    for (const c of this.chains) if (h >= c.initialHeight && h <= c.lastHeight) return c.block(h).ns
    throw new Error(`height ${h} outside the recordings`)
  }
  timeOf(h: number): string {
    for (const c of this.chains) if (h >= c.initialHeight && h <= c.lastHeight) return c.block(h).time
    throw new Error(`height ${h} outside the recordings`)
  }
  get lastHeight(): number {
    return this.chains[this.chains.length - 1].lastHeight
  }

  ownerOf(vsId: string): string {
    const v = this.vs.get(vsId)
    if (!v) throw new Error(`unknown vs ${vsId}`)
    return v[0].v.corporation_id
  }
  vsOfCorp(corp: string, h: number): VsState[] {
    return this.vsIds(h)
      .map((id) => this.vsAt(id, h) as VsState)
      .filter((s) => s.corporation_id === corp)
  }

  // Identifier history rows as seen at height h (a rotation after h is not yet known)
  rowsAt(h: number): (VidRow & { current: boolean })[] {
    const out: (VidRow & { current: boolean })[] = []
    for (const r of this.rows) {
      if (r.acquired_height > h) continue
      const closed = r.replaced_height !== null && r.replaced_height <= h
      out.push(
        closed
          ? { ...r, current: false }
          : { ...r, replaced_at: null, replaced_height: null, transition_until: null, current: true }
      )
    }
    return out
  }

  // Council

  councilMembers(h: number): Member[] {
    return this.groupAt(this.councilGroup, h)?.members ?? []
  }

  // Seeding

  private seed(c: ChainM2): void {
    const g = c.appState
    const h = c.initialHeight
    const genesisNs = parseNs(c.genesisTimeRaw)
    const gTime = c.genesisTime
    for (const cp of g.co.corporations) {
      this.put(this.corps, cp.id, h, {
        id: cp.id,
        policy_address: cp.policy_address,
        created: cp.created,
        language: cp.language,
        vs_id: cp.vs_id,
        creation_fee: null,
      })
      this.corpOfPolicy.set(cp.policy_address, cp.id)
      this.item(this.corpItems, cp.id, h, genesisNs, gTime)
    }
    const budgets = new Map<string, Coin[]>(
      (g.vs.vs_account_budgets ?? []).map((b: any) => [String(b.vs_id), sortCoins(b.spend_limit ?? [])])
    )
    for (const v of g.vs.verifiable_services) {
      this.put(this.vs, v.id, h, {
        id: v.id,
        corporation_id: v.corporation_id,
        vid: v.vid,
        vs_account: v.vs_account,
        msg_types: v.msg_types,
        period: v.period ?? null,
        spend_limit: budgets.get(String(v.id)) ?? [],
        fee_spend_limit: sortCoins(v.fee_spend_limit),
        created: v.created,
        creation_fee: null,
        reserved_vid: v.reserved_vid || null,
      })
      this.rows.push({
        vid: v.vid,
        vs_id: v.id,
        acquired_at: v.created,
        acquired_height: h,
        replaced_at: null,
        replaced_height: null,
        transition_until: null,
        seq: this.rowSeq++,
      })
      this.item(this.vsItems, v.id, h, genesisNs, gTime)
    }
    // group 1 is the council whose policy is the council account
    const policies: any[] = g.group.group_policies
    const council = policies.find((p) => p.group_id === '1')
    this.councilAccount = council.address
    for (const gr of g.group.groups) {
      const policy = policies.find((p) => p.group_id === gr.id)
      const anchoring = policy && (policy.address === this.councilAccount || this.corpOfPolicy.has(policy.address))
      if (!anchoring) continue
      const members: Member[] = g.group.group_members
        .filter((x: any) => x.group_id === gr.id)
        .map((x: any) => ({ ...x.member, added_at: encodeNs(x.member.added_at) }))
        .sort((x: Member, y: Member) => (x.address < y.address ? -1 : 1))
      this.put(this.groups, gr.id, h, {
        group_id: gr.id,
        version: Number(gr.version),
        total_weight: gr.total_weight,
        metadata: gr.metadata,
        created_at: encodeNs(gr.created_at),
        policy: {
          address: policy.address,
          version: Number(policy.version),
          decision_policy: policy.decision_policy,
          metadata: policy.metadata,
          created_at: encodeNs(policy.created_at),
        },
        members,
      })
      this.groupOfPolicy.set(policy.address, gr.id)
      const corp = this.corpOfPolicy.get(policy.address)
      if (corp) this.groupOfCorp.set(corp, gr.id)
    }
    for (const gv of g.gf.versions) {
      if (gv.corporation_id === '0') continue
      const doc = g.gf.documents.find((d: any) => d.gfv_id === gv.id)
      this.gfOfCorp.set(gv.corporation_id, { gfv: gv.id, gfd: doc?.id ?? '' })
    }
    for (const p of g.group.proposals ?? []) this.seedProposal(p, h, genesisNs)
    for (const val of g.staking.validators) {
      if (BigInt(val.tokens) <= 0n || (g.poa?.holds ?? []).length > 0) continue
      const account = accountOfValoper(val.operator_address)
      this.seats.push([
        {
          h,
          v: {
            seq: this.seatSeq++,
            account,
            valoper: val.operator_address,
            status: 'SEATED',
            jailed: val.jailed,
            tokens: { denom: g.staking.params.bond_denom, amount: val.tokens },
            added_at: gTime,
            added_height: h,
            add_proposal_id: null,
            removed_at: null,
            removed_height: null,
            removal: null,
            remove_proposal_id: null,
            unbonded_at: null,
            unbonded_height: null,
            consensus: consensusOf(val.consensus_pubkey.key),
          },
        },
      ])
    }
  }

  private item(
    map: Map<string, { h: number; ns: bigint; time: string }[]>,
    key: string,
    h: number,
    ns: bigint,
    time: string
  ) {
    const l = map.get(key) ?? []
    l.push({ h, ns, time })
    map.set(key, l)
  }

  modifiedOf(kind: 'corp' | 'vs', id: string, h: number): { time: string; h: number } | null {
    const l = (kind === 'corp' ? this.corpItems : this.vsItems).get(id) ?? []
    let found: { time: string; h: number } | null = null
    for (const e of l) if (e.h <= h) found = { time: e.time, h: e.h }
    return found
  }

  private seedProposal(p: any, h: number, ns: bigint): void {
    if (!this.groupOfPolicy.has(p.group_policy_address)) return
    this.put(this.proposals, p.id, h, {
      id: p.id,
      group_policy_address: p.group_policy_address,
      metadata: p.metadata,
      proposers: p.proposers,
      submit_time: encodeNs(p.submit_time),
      group_version: Number(p.group_version),
      group_policy_version: Number(p.group_policy_version),
      status: p.status,
      final_tally_result: p.final_tally_result,
      voting_period_end: encodeNs(p.voting_period_end),
      executor_result: p.executor_result,
      messages: p.messages,
      title: p.title,
      summary: p.summary,
      executed_height: null,
      exec_tx_hash: null,
      used_weights: null,
      council_proposal_id: null,
      modified_h: h,
      modified_ns: ns,
      submit_h: h,
    })
  }

  // Events

  private block(b: BlockM2): void {
    for (const tx of b.txs) {
      if (tx.code !== 0) continue
      this.tx(b, tx)
    }
    for (const ev of b.finalize) this.endEvent(b, ev)
    this.closeDue(b)
  }

  // The end blocker of the first block after voting_period_end tallies a proposal still open, with no event
  private closeDue(b: BlockM2): void {
    for (const id of this.proposals.keys()) {
      const p = this.cloneProposal(id, b.height)
      if (p?.status !== 'PROPOSAL_STATUS_SUBMITTED' || b.ns <= parseNs(rawOf(p.voting_period_end))) continue
      this.freeze(p, this.accepts(p, b.height) ? 'PROPOSAL_STATUS_ACCEPTED' : 'PROPOSAL_STATUS_REJECTED', b.height)
      this.setProposal(b.height, p, b)
    }
  }

  // The decision policy in force accepts the tally at the end of the voting period
  private accepts(p: ProposalState, h: number): boolean {
    const g = this.groupAt(this.groupOfPolicy.get(p.group_policy_address) as string, h) as GroupState
    const yes = decOf(this.tallyAt(p, h).tally.yes_count)
    const total = decOf(g.total_weight)
    const policy = g.policy.decision_policy
    if (policy['@type'].endsWith('ThresholdDecisionPolicy')) return yes >= decOf(policy.threshold)
    return total !== 0n && yes * 10n ** 18n >= decOf(policy.percentage) * total
  }

  private msgOf(tx: TxM2, ev: Ev): any {
    if (ev.attrs.msg !== undefined) return JSON.parse(ev.attrs.msg)
    if (ev.msgIndex !== null && tx.msgs[ev.msgIndex]) return tx.msgs[ev.msgIndex].body
    return {}
  }

  private tx(b: BlockM2, tx: TxM2): void {
    // per top-level message context for the x/group proposal flow
    const ctx = new Map<number, Ctx>()
    for (const ev of tx.events) {
      const mi = ev.msgIndex ?? -1
      let c = ctx.get(mi)
      if (!c) {
        c = {
          outer: null,
          implicit: [],
          execMsgs: [],
          nextSubmit: 0,
          nextVote: 0,
          topVoteDone: false,
          taken: new Map(),
          after: [],
        }
        ctx.set(mi, c)
      }
      const top: RawMsg | undefined = tx.msgs[mi]
      if (isGroupEvent(ev)) this.groupEvent(b, tx, ev, top, c)
      else this.vprEvent(b, tx, ev)
      const next = tx.events[tx.events.indexOf(ev) + 1]
      if ((next?.msgIndex ?? -1) !== mi) {
        for (const run of c.after) run()
        c.after = []
      }
    }
    // x/slashing MsgUnjail has no event
    tx.msgs.forEach((m) => {
      if (m.url === '/cosmos.slashing.v1beta1.MsgUnjail') this.unjail(b, m)
    })
  }

  private unjail(b: BlockM2, m: RawMsg): void {
    const valoper = m.body.validator_addr
    for (const list of this.seats) {
      const s = list[list.length - 1].v
      if (s.valoper === valoper && s.jailed) this.put2(list, b.height, { ...s, jailed: false })
    }
  }

  private put2<T>(list: Versioned<T>[], h: number, v: T): void {
    const last = list[list.length - 1]
    if (last && last.h === h) last.v = v
    else list.push({ h, v })
  }

  private vprEvent(b: BlockM2, tx: TxM2, ev: Ev): void {
    const h = b.height
    const a = ev.attrs
    const key = `${ev.module ?? ''}/${ev.type}`
    switch (key) {
      case 'co/create_corporation': {
        const msg = this.msgOf(tx, ev)
        const id = a.corporation_id
        this.put(this.corps, id, h, {
          id,
          policy_address: a.policy_address,
          created: a.now,
          language: msg.language ?? '',
          vs_id: a.vs_id ?? null,
          creation_fee: { denom: 'uvna', amount: a.creation_fee },
        })
        this.corpOfPolicy.set(a.policy_address, id)
        this.item(this.corpItems, id, h, b.ns, b.time)
        this.gfOfCorp.set(id, { gfv: a.gfv_id, gfd: a.gfd_id })
        // the own entry
        const terms = termsOf(msg)
        if (a.vs_id) {
          this.put(this.vs, a.vs_id, h, {
            id: a.vs_id,
            corporation_id: id,
            vid: a.vid,
            vs_account: a.vs_account ?? '',
            ...terms,
            created: a.now,
            creation_fee: null,
            reserved_vid: null,
          })
          this.item(this.vsItems, a.vs_id, h, b.ns, b.time)
          this.openRow(a.vid, a.vs_id, a.now, h)
        }
        // the group of the batch
        const created = tx.events.find(
          (e) => e.type === 'cosmos.group.v1.EventCreateGroup' && e.msgIndex === ev.msgIndex
        )
        if (created) this.createGroup(b, jattr(created, 'group_id'), a.policy_address, id, msg)
        break
      }
      case 'co/update_corporation': {
        const cur = this.corpAt(a.corporation_id, h) as CorpState
        this.put(this.corps, a.corporation_id, h, { ...cur, vs_id: a.vs_id })
        this.item(this.corpItems, a.corporation_id, h, b.ns, b.time)
        break
      }
      case 'vs/register_verifiable_service': {
        const msg = this.msgOf(tx, ev)
        this.put(this.vs, a.vs_id, h, {
          id: a.vs_id,
          corporation_id: a.corporation_id,
          vid: a.vid,
          vs_account: a.vs_account ?? '',
          ...termsOf(msg),
          created: a.now,
          creation_fee: { denom: 'uvna', amount: a.creation_fee },
          reserved_vid: null,
        })
        this.item(this.vsItems, a.vs_id, h, b.ns, b.time)
        this.openRow(a.vid, a.vs_id, a.now, h)
        break
      }
      case 'vs/update_verifiable_service': {
        const msg = this.msgOf(tx, ev)
        const cur = this.vsAt(a.vs_id, h) as VsState
        const account = a.vs_account ?? ''
        const terms =
          account === '' || (msg.vs_account_msg_types ?? []).length === 0
            ? { msg_types: [], spend_limit: [], fee_spend_limit: [], period: null }
            : termsOf(msg)
        // a changed reservation is named by the attributes, absent when empty
        const reserved = a.reserved_vid || a.former_reserved_vid ? (a.reserved_vid ?? null) : cur.reserved_vid
        this.put(this.vs, a.vs_id, h, { ...cur, vs_account: account, ...terms, reserved_vid: reserved })
        this.item(this.vsItems, a.vs_id, h, b.ns, b.time)
        break
      }
      case 'vs/rotate_verifiable_identifier': {
        const cur = this.vsAt(a.vs_id, h) as VsState
        this.put(this.vs, a.vs_id, h, { ...cur, vid: a.vid, reserved_vid: a.former })
        this.item(this.vsItems, a.vs_id, h, b.ns, b.time)
        const open = [...this.rows]
          .reverse()
          .find((r) => r.vs_id === a.vs_id && r.vid === a.former && r.replaced_at === null)
        if (open) {
          open.replaced_at = a.now
          open.replaced_height = h
          open.transition_until = a.transition_until
        }
        this.openRow(a.vid, a.vs_id, a.now, h)
        break
      }
      case 'co/set_sponsor':
        this.laterCorps.add(a.corporation_id)
        break
      case 'gf/increase_active_governance_framework_version':
        if (a.ecosystem_id === undefined && a.network === undefined && a.corporation_id)
          this.laterCorps.add(a.corporation_id)
        break
      case 'gf/accept_governance_framework_version':
        if (a.network === 'true' && a.corporation_id) this.laterCorps.add(a.corporation_id)
        break
      case 'de/revoke_sponsorship':
        if (a.sponsored_corporation_id) this.laterCorps.add(a.sponsored_corporation_id)
        break
      case 'de/set_vs_account_authorization':
      case 'de/revoke_vs_account_authorization':
      case 'ac/trigger_resolver':
        if (a.vs_id) this.laterVs.add(a.vs_id)
        break
      default:
        break
    }
    // poa events carry no module attribute
    if (ev.module === null && (ev.type === 'add_validator' || ev.type === 'remove_validator')) this.poaEvent(b, tx, ev)
    if (ev.module === null && ev.type === 'complete_unbonding') this.unbonding(b, ev)
    if (ev.module === null && ev.type === 'slash') this.slash(b, ev)
  }

  private endEvent(b: BlockM2, ev: Ev): void {
    if (isGroupEvent(ev)) {
      const c: Ctx = {
        outer: null,
        implicit: [],
        execMsgs: [],
        nextSubmit: 0,
        nextVote: 0,
        topVoteDone: false,
        taken: new Map(),
        after: [],
      }
      this.groupEvent(b, null, ev, undefined, c)
    } else if (ev.module === null && ev.type === 'complete_unbonding') this.unbonding(b, ev)
    else if (ev.module === null && ev.type === 'slash') this.slash(b, ev)
    else if (ev.module === null && (ev.type === 'add_validator' || ev.type === 'remove_validator'))
      this.poaEvent(b, null, ev)
  }

  // The proposal whose execution ran the event: the first EventExec after it in the same message (the innermost one)
  // The proposal that executed the message of the event: the first execution after it whose proposal holds that
  // message itself (a proposal can execute another one, whose EventExec comes first)
  private executingProposal(tx: TxM2 | null, ev: Ev, h: number, types: string[]): string | null {
    if (!tx) return null
    const from = tx.events.indexOf(ev)
    for (const e of tx.events.slice(from + 1)) {
      if (e.msgIndex !== ev.msgIndex || e.type !== 'cosmos.group.v1.EventExec') continue
      const pid = jattr(e, 'proposal_id') as string
      const held = (this.proposalAt(pid, h)?.messages ?? []) as any[]
      if (held.some((m) => types.some((t) => String(m['@type']).endsWith(t)))) return pid
    }
    return null
  }

  private poaEvent(b: BlockM2, tx: TxM2 | null, ev: Ev): void {
    const h = b.height
    const account = ev.attrs.validator.toLowerCase()
    if (ev.type === 'add_validator') {
      const msg = tx ? this.msgOf(tx, ev) : {}
      const pubkey = msg?.pubkey?.key
      const list: Versioned<SeatState>[] = [
        {
          h,
          v: {
            seq: this.seatSeq++,
            account,
            valoper: valoperOf(account),
            status: 'SEATED',
            jailed: false,
            tokens: { denom: 'uvna', amount: ev.attrs.tokens },
            added_at: b.time,
            added_height: h,
            add_proposal_id: this.executingProposal(tx, ev, h, ['MsgAddValidator']),
            removed_at: null,
            removed_height: null,
            removal: null,
            remove_proposal_id: null,
            unbonded_at: null,
            unbonded_height: null,
            consensus: pubkey ? consensusOf(pubkey) : null,
          },
        },
      ]
      this.seats.push(list)
      return
    }
    // the council removes through MsgRemoveValidator (it names an authority), the validator through MsgSelfRemoveValidator
    const msg = tx ? this.msgOf(tx, ev) : {}
    const removal = msg?.authority !== undefined ? 'COUNCIL' : 'SELF'
    for (const list of this.seats) {
      const s = list[list.length - 1].v
      if (s.account === account && s.status === 'SEATED') {
        this.put2(list, h, {
          ...s,
          status: 'UNBONDING',
          removed_at: b.time,
          removed_height: h,
          removal,
          remove_proposal_id: this.executingProposal(tx, ev, h, ['MsgRemoveValidator', 'MsgSelfRemoveValidator']),
        })
      }
    }
  }

  private unbonding(b: BlockM2, ev: Ev): void {
    const valoper = ev.attrs.validator
    // unbondings of one validator complete in the order the seats were removed
    for (const list of this.seats) {
      const s = list[list.length - 1].v
      if (s.valoper === valoper && s.status === 'UNBONDING') {
        this.put2(list, b.height, { ...s, status: 'UNBONDED', unbonded_at: b.time, unbonded_height: b.height })
        return
      }
    }
  }

  private slash(b: BlockM2, ev: Ev): void {
    const cons = ev.attrs.jailed
    if (!cons) return
    for (const list of this.seats) {
      const s = list[list.length - 1].v
      if (s.consensus === cons) this.put2(list, b.height, { ...s, jailed: true })
    }
  }

  private openRow(vid: string, vsId: string, at: string, h: number): void {
    this.rows.push({
      vid,
      vs_id: vsId,
      acquired_at: at,
      acquired_height: h,
      replaced_at: null,
      replaced_height: null,
      transition_until: null,
      seq: this.rowSeq++,
    })
  }

  // Groups

  private createGroup(b: BlockM2, groupId: string, policy: string, corp: string, msg: any): void {
    const members: Member[] = msg.members.map((m: any) => ({
      address: m.address,
      weight: m.weight,
      metadata: m.metadata ?? '',
      added_at: b.time,
    }))
    this.put(this.groups, groupId, b.height, {
      group_id: groupId,
      version: 2,
      total_weight: decText(members.reduce((s, m) => s + decOf(m.weight), 0n)),
      metadata: msg.group_metadata ?? '',
      created_at: b.time,
      policy: {
        address: policy,
        version: 2,
        decision_policy: policyJson(msg.decision_policy),
        metadata: msg.group_policy_metadata ?? '',
        created_at: b.time,
      },
      members: members.sort((x, y) => (x.address < y.address ? -1 : 1)),
    })
    this.groupOfPolicy.set(policy, groupId)
    this.groupOfCorp.set(corp, groupId)
  }

  private weightOf(group: GroupState | null, voter: string): string | null {
    return group?.members.find((m) => m.address === voter)?.weight ?? null
  }

  // the tally of the votes of a proposal with the weights of the group at height h
  tallyAt(p: ProposalState, h: number): { tally: Tally; weights: Record<string, string | null> } {
    const group = this.groupAt(this.groupOfPolicy.get(p.group_policy_address) as string, h)
    const sums: Record<keyof Tally, bigint> = { yes_count: 0n, abstain_count: 0n, no_count: 0n, no_with_veto_count: 0n }
    const weights: Record<string, string | null> = {}
    for (const v of this.votes) {
      if (v.proposal_id !== p.id || v.h > h) continue
      const w = this.weightOf(group, v.voter)
      weights[v.voter] = w
      if (w === null) continue
      sums[OPTION_FIELD[v.option]] += decOf(w)
    }
    return {
      tally: {
        yes_count: decText(sums.yes_count),
        abstain_count: decText(sums.abstain_count),
        no_count: decText(sums.no_count),
        no_with_veto_count: decText(sums.no_with_veto_count),
      },
      weights,
    }
  }

  private setProposal(h: number, p: ProposalState, b: BlockM2): void {
    p.modified_h = h
    p.modified_ns = b.ns
    this.put(this.proposals, p.id, h, p)
  }

  private cloneProposal(id: string, h: number): ProposalState | null {
    const cur = this.proposalAt(id, h)
    return cur ? { ...cur, final_tally_result: { ...cur.final_tally_result } } : null
  }

  private groupEvent(b: BlockM2, tx: TxM2 | null, ev: Ev, top: RawMsg | undefined, c: Ctx): void {
    const h = b.height
    const name = groupEventName(ev)
    if (name === 'EventSubmitProposal') {
      const pid = jattr(ev, 'proposal_id') as string
      let data: any
      if (top?.url.endsWith('MsgSubmitProposal') && c.outer === null) {
        data = top.body
        c.outer = pid
        c.execMsgs = data.messages
        if (data.exec === 'EXEC_TRY') c.implicit = [...data.proposers]
      } else {
        data = c.execMsgs.filter((m) => m['@type'].endsWith('MsgSubmitProposal'))[c.nextSubmit++]
        if (c.outer && data?.group_policy_address === this.councilAccount) this.linkCouncil(c.outer, pid, h)
      }
      if (!data || !this.groupOfPolicy.has(data.group_policy_address)) return
      const group = this.groupAt(this.groupOfPolicy.get(data.group_policy_address) as string, h) as GroupState
      const voting = group.policy.decision_policy.windows.voting_period as string
      const submit = b.time
      this.put(this.proposals, pid, h, {
        id: pid,
        group_policy_address: data.group_policy_address,
        metadata: data.metadata,
        proposers: data.proposers,
        submit_time: submit,
        group_version: group.version,
        group_policy_version: group.policy.version,
        status: 'PROPOSAL_STATUS_SUBMITTED',
        final_tally_result: { ...ZERO_TALLY },
        voting_period_end: addSeconds(b.timeRaw, Number(voting.replace('s', ''))),
        executor_result: 'PROPOSAL_EXECUTOR_RESULT_NOT_RUN',
        messages: data.messages,
        title: data.title,
        summary: data.summary,
        executed_height: null,
        exec_tx_hash: null,
        used_weights: null,
        council_proposal_id: null,
        modified_h: h,
        modified_ns: b.ns,
        submit_h: h,
      })
      const created = this.proposalAt(pid, h) as ProposalState
      // a corporation proposal that votes on a council proposal knows its link from its first message
      const first = (data.messages as any[]).find(
        (m) => m['@type'].endsWith('MsgVote') && this.isCouncilProposal(m.proposal_id, h)
      )
      if (first) created.council_proposal_id = String(first.proposal_id)
      return
    }
    if (name === 'EventVote') {
      const pid = jattr(ev, 'proposal_id') as string
      if (!this.proposalAt(pid, h)) return
      let voter: string
      let option: string
      let metadata = ''
      let via: string | null = null
      if (c.outer === pid && c.implicit.length > 0) {
        voter = c.implicit.shift() as string
        option = 'VOTE_OPTION_YES'
      } else if (top?.url.endsWith('MsgVote') && !c.topVoteDone && String(top.body.proposal_id) === pid) {
        c.topVoteDone = true
        c.outer = pid
        voter = top.body.voter
        option = top.body.option
        metadata = top.body.metadata
        const stored = this.proposalAt(pid, h) as ProposalState
        c.execMsgs = stored.messages
      } else {
        const inner = c.execMsgs.filter((m) => m['@type'].endsWith('MsgVote') && String(m.proposal_id) === pid)[
          c.nextVote++
        ]
        if (!inner) return
        voter = inner.voter
        option = inner.option
        metadata = inner.metadata
        via = c.outer
      }
      this.votes.push({
        seq: this.voteSeq++,
        h,
        proposal_id: pid,
        voter,
        option,
        metadata,
        submit_time: b.time,
        via_proposal_id: via,
      })
      const p = this.cloneProposal(pid, h) as ProposalState
      this.setProposal(h, p, b)
      return
    }
    if (name === 'EventExec') {
      const pid = jattr(ev, 'proposal_id') as string
      const p = this.cloneProposal(pid, h)
      if (!p) return
      if (top && c.outer === null) {
        c.outer = pid
        c.execMsgs = p.messages
      }
      const result = jattr(ev, 'result') as string
      p.executor_result = result
      if (result !== 'PROPOSAL_EXECUTOR_RESULT_NOT_RUN' && p.status === 'PROPOSAL_STATUS_SUBMITTED') {
        this.freeze(p, 'PROPOSAL_STATUS_ACCEPTED', h)
      }
      if (result === 'PROPOSAL_EXECUTOR_RESULT_SUCCESS') {
        p.executed_height = h
        p.exec_tx_hash = tx ? tx.hash : null
      }
      this.setProposal(h, p, b)
      return
    }
    if (name === 'EventProposalPruned') {
      const pid = jattr(ev, 'proposal_id') as string
      const p = this.cloneProposal(pid, h)
      if (!p) return
      const status = jattr(ev, 'status') as string
      const before = JSON.stringify([p.status, p.final_tally_result])
      if (p.status === 'PROPOSAL_STATUS_SUBMITTED') this.freeze(p, status, h)
      const tally = ev.attrs.tally_result ? JSON.parse(ev.attrs.tally_result) : null
      if (tally) p.final_tally_result = tally
      p.status = status
      if (JSON.stringify([p.status, p.final_tally_result]) === before) this.put(this.proposals, p.id, h, p)
      else this.setProposal(h, p, b)
      return
    }
    if (name === 'EventTallyError') {
      const p = this.cloneProposal(jattr(ev, 'proposal_id'), h)
      if (!p) return
      p.status = 'PROPOSAL_STATUS_REJECTED'
      this.setProposal(h, p, b)
      return
    }
    if (name === 'EventWithdrawProposal') {
      const p = this.cloneProposal(jattr(ev, 'proposal_id'), h)
      if (!p) return
      p.status = 'PROPOSAL_STATUS_WITHDRAWN'
      this.setProposal(h, p, b)
      return
    }
    // x/group state changes of the groups the model tracks
    if (name === 'EventUpdateGroup' || name === 'EventLeaveGroup') {
      const gid = jattr(ev, 'group_id') as string
      const g = this.groupAt(gid, h)
      if (!g) return
      const found = this.updateMsg(top, c, ['MsgUpdateGroupMembers', 'MsgUpdateGroupMetadata', 'MsgLeaveGroup'], gid, h)
      if (!found || !tx) return
      // the create batch is handled with create_corporation
      if (tx.events.some((e) => e.type === 'create_corporation' && e.msgIndex === ev.msgIndex)) return
      const apply = () => {
        const cur = this.groupAt(gid, h) as GroupState
        const msg = found.body
        const next: GroupState = { ...cur, members: cur.members.map((m) => ({ ...m })), version: cur.version + 1 }
        if (found.url.endsWith('MsgUpdateGroupMembers')) {
          for (const u of msg.member_updates) {
            const i = next.members.findIndex((m) => m.address === u.address)
            if (decOf(u.weight) === 0n) {
              if (i >= 0) next.members.splice(i, 1)
            } else if (i >= 0) next.members[i] = { ...next.members[i], weight: u.weight, metadata: u.metadata }
            else next.members.push({ address: u.address, weight: u.weight, metadata: u.metadata, added_at: b.time })
          }
        } else if (found.url.endsWith('MsgUpdateGroupMetadata')) {
          next.metadata = msg.metadata
        } else if (found.url.endsWith('MsgLeaveGroup')) {
          next.members = next.members.filter((m) => m.address !== msg.address)
        }
        next.total_weight = decText(next.members.reduce((t, m) => t + decOf(m.weight), 0n))
        this.put(this.groups, gid, h, next)
      }
      if (found.inner) c.after.push(apply)
      else apply()
      return
    }
    if (name === 'EventUpdateGroupPolicy') {
      const addr = jattr(ev, 'address') as string
      const gid = this.groupOfPolicy.get(addr)
      if (!gid) return
      if (tx?.events.some((e) => e.type === 'create_corporation' && e.msgIndex === ev.msgIndex)) return
      const found = this.updateMsg(
        top,
        c,
        ['MsgUpdateGroupPolicyDecisionPolicy', 'MsgUpdateGroupPolicyMetadata'],
        addr,
        h
      )
      const apply = () => {
        const cur = this.groupAt(gid, h) as GroupState
        const next: GroupState = { ...cur, policy: { ...cur.policy, version: cur.policy.version + 1 } }
        const msg = found?.body
        if (found?.url.endsWith('MsgUpdateGroupPolicyDecisionPolicy'))
          next.policy.decision_policy = policyJson(msg.decision_policy)
        if (found?.url.endsWith('MsgUpdateGroupPolicyMetadata')) next.policy.metadata = msg.metadata
        this.put(this.groups, gid, h, next)
        // submitted proposals of the policy are aborted
        for (const id of this.proposals.keys()) {
          const p = this.cloneProposal(id, h)
          if (p && p.group_policy_address === addr && p.status === 'PROPOSAL_STATUS_SUBMITTED') {
            p.status = 'PROPOSAL_STATUS_ABORTED'
            this.setProposal(h, p, b)
          }
        }
      }
      if (found?.inner) c.after.push(apply)
      else apply()
    }
  }

  // The message behind an update event: the top-level one, else the next one of those types that an executed proposal
  // holds for the target (a group id, a policy address or a leaving member), in message order
  private updateMsg(
    top: RawMsg | undefined,
    c: Ctx,
    suffixes: string[],
    target: string,
    h: number
  ): { url: string; body: any; inner: boolean } | undefined {
    if (top && suffixes.some((x) => top.url.endsWith(x))) return { ...top, inner: false }
    // a MsgExec runs the messages of its proposal before the EventExec that names it
    const msgs: any[] =
      c.execMsgs.length === 0 && top?.url.endsWith('MsgExec')
        ? (this.proposalAt(String(top.body.proposal_id), h)?.messages ?? [])
        : c.execMsgs
    // an executed proposal can hold a MsgExec of another
    const flat = (list: any[]): any[] =>
      list.flatMap((m) =>
        String(m['@type']).endsWith('cosmos.group.v1.MsgExec')
          ? flat(this.proposalAt(String(m.proposal_id), h)?.messages ?? [])
          : [m]
      )
    const held = flat(msgs).filter(
      (m) =>
        suffixes.some((x) => String(m['@type']).endsWith(x)) &&
        [m.group_id, m.group_policy_address].some((v) => v !== undefined && String(v) === target)
    )
    const at = c.taken.get(target) ?? 0
    c.taken.set(target, at + 1)
    const m = held[at]
    return m ? { url: m['@type'], body: m, inner: true } : undefined
  }

  private isCouncilProposal(id: string, h: number): boolean {
    const p = this.proposalAt(String(id), h)
    return p?.group_policy_address === this.councilAccount
  }

  private linkCouncil(outer: string, created: string, h: number): void {
    const p = this.cloneProposal(outer, h)
    if (p && p.council_proposal_id === null) {
      p.council_proposal_id = created
      this.put(this.proposals, p.id, h, p)
    }
  }

  private freeze(p: ProposalState, status: string, h: number): void {
    const { tally, weights } = this.tallyAt(p, h)
    p.status = status
    p.final_tally_result = tally
    p.used_weights = weights
  }

  // Derived values

  tallyOf(p: ProposalState, h: number): Tally {
    return p.status === 'PROPOSAL_STATUS_SUBMITTED' ? this.tallyAt(p, h).tally : p.final_tally_result
  }

  voteWeight(v: VoteRow, p: ProposalState, h: number): string | null {
    if (p.used_weights && (p.status === 'PROPOSAL_STATUS_ACCEPTED' || p.status === 'PROPOSAL_STATUS_REJECTED'))
      return p.used_weights[v.voter] ?? null
    return this.weightOf(this.groupAt(this.groupOfPolicy.get(p.group_policy_address) as string, h), v.voter)
  }

  decision(
    p: ProposalState,
    h: number
  ): { required_yes_weight: string | null; missing_yes_weight: string | null; can_still_pass: boolean } | null {
    if (p.status !== 'PROPOSAL_STATUS_SUBMITTED') return null
    const g = this.groupAt(this.groupOfPolicy.get(p.group_policy_address) as string, h) as GroupState
    const total = decOf(g.total_weight)
    const t = this.tallyOf(p, h)
    const yes = decOf(t.yes_count)
    const counted = yes + decOf(t.abstain_count) + decOf(t.no_count) + decOf(t.no_with_veto_count)
    const policy = g.policy.decision_policy
    let required: bigint | null
    let canPass: boolean
    const best = yes + (total - counted)
    if (policy['@type'].endsWith('ThresholdDecisionPolicy')) {
      const th = decOf(policy.threshold)
      required = th < total ? th : total
      canPass = best >= th
    } else {
      const pct = decOf(policy.percentage)
      required = total === 0n ? null : decMul(pct, total)
      // yes / total >= percentage, compared exactly
      canPass = total !== 0n && best * 10n ** 18n >= pct * total
    }
    return {
      required_yes_weight: required === null ? null : decText(required),
      missing_yes_weight: required === null ? null : decText(required > yes ? required - yes : 0n),
      can_still_pass: canPass,
    }
  }

  earliestExecution(p: ProposalState, h: number): string | null {
    const open = p.status === 'PROPOSAL_STATUS_SUBMITTED'
    const retry = p.status === 'PROPOSAL_STATUS_ACCEPTED' && p.executor_result === 'PROPOSAL_EXECUTOR_RESULT_NOT_RUN'
    if (!open && !retry) return null
    const g = this.groupAt(this.groupOfPolicy.get(p.group_policy_address) as string, h) as GroupState
    const min = g.policy.decision_policy.windows.min_execution_period as string
    return renderNs(parseNs(rawOf(p.submit_time)) + BigInt(min.replace('s', '')) * 1_000_000_000n)
  }

  corporationOfPolicy(addr: string): string | null {
    return this.corpOfPolicy.get(addr) ?? null
  }
}

interface Ctx {
  outer: string | null
  implicit: string[]
  execMsgs: any[]
  nextSubmit: number
  nextVote: number
  taken: Map<string, number>
  // group changes an executed proposal makes: they come after the tally that ran before the messages
  after: (() => void)[]
  topVoteDone: boolean
}

// raw time text back from the E1 rendering (the rendering is a valid RFC 3339 time)
const rawOf = (rendered: string): string => rendered

// genesis times of x/group carry 9 digits; the E1 rendering drops trailing zero groups
function encodeNs(raw: string): string {
  return renderNs(parseNs(raw))
}

function termsOf(msg: any): {
  msg_types: string[]
  spend_limit: Coin[]
  fee_spend_limit: Coin[]
  period: string | null
} {
  const types: string[] = msg.vs_account_msg_types ?? []
  if (types.length === 0) return { msg_types: [], spend_limit: [], fee_spend_limit: [], period: null }
  return {
    msg_types: types,
    spend_limit: sortCoins(msg.vs_account_spend_limit ?? []),
    fee_spend_limit: sortCoins(msg.vs_account_fee_spend_limit ?? []),
    period: periodOf(msg.vs_account_period),
  }
}

export function exportGenesis(): any {
  return JSON.parse(readFileSync(EXPORT918, 'utf8'))
}

let cached: Model | null = null
export function model(): Model {
  cached ??= Model.build([SEG1, SEG2])
  return cached
}
