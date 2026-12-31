// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The expected governance framework state, the expected ActivityItems of its events and the expected answers of the
// M3b methods, built from the recordings by the rules of the spec. No src/ import.
import {
  addSeconds,
  type BlockR,
  type ChainR,
  type Located,
  located,
  messageOf,
  parseNs,
  renderNs,
  wholeSeconds,
  ZERO_TIME,
} from './_recording'

export interface Gfv {
  id: string
  ecosystem_id: string | null
  corporation_id: string | null
  created: string
  version: number
  active_since: string | null
  // the deadline kept per version, the `acceptance_deadline` of the response
  deadline: string | null
}

export interface Gfd {
  id: string
  gfv_id: string
  created: string
  language: string
  url: string
  digest_sri: string
  modified: string
  // null for a genesis document and for the first document of an ecosystem or corporation (L2324)
  creation_fee: { denom: string; amount: string } | null
}

export interface Acc {
  // creation rank, the order of the row ids
  row: number
  ecosystem_id: string
  corporation_id: string
  version: number
  accepted: string
}

export interface Corp {
  id: string
  language: string
  created: string
  created_height: number
  active_version: number
  deadline: string | null
  accepted_ngf_version: number
  // `now` of the latest network acceptance, the creation `now`; null for a genesis corporation
  accepted: string | null
  vs_id: string
}

export interface Eco {
  id: string
  vs_id: string
  language: string
  created: string
  created_height: number
  active_version: number
  deadline: string | null
}

export interface State {
  gfv: Record<string, Gfv>
  gfd: Record<string, Gfd>
  acc: Record<string, Acc>
  ngfVersions: string[]
  ngfDeadline: string | null
  corps: Record<string, Corp>
  ecos: Record<string, Eco>
  graceMin: string
  documentFee: string
  vprId: string
}

export interface Item {
  seq: number
  height: number
  origin: 'TX' | 'PROPOSAL' | 'END_BLOCK' | 'GENESIS'
  time: string
  tx_hash: string | null
  msg_index: number | null
  event: { module: string; type: string } | null
  entity_type: string
  entity_key: string
  changes: Record<string, any>
  // keys the spec leaves open in `changes`
  optional: string[]
  previous: Record<string, any>
  // acting corporation of the event, null on network paths and for GENESIS
  corporation_id: string | null
  vs_ids: string[]
  network: boolean
  // the item belongs to a restart GENESIS compare
  restart: boolean
}

export interface HistRow {
  // the item that carries the acceptance
  height: number
  origin: 'TX' | 'PROPOSAL' | 'GENESIS'
  tx_hash: string | null
  event: string | null
  corporation_id: string
  ecosystem_id: string | null
  version: number
  accepted: string | null
}

const clone = <T>(v: T): T => JSON.parse(JSON.stringify(v))

export const fold = (s: string): string => s.replace(/[A-Z]/g, (c) => c.toLowerCase())

const idOrNull = (v: unknown): string | null => (v === undefined || v === null || String(v) === '0' ? null : String(v))

export const subjectOf = (g: Gfv): 'ECOSYSTEM' | 'CORPORATION' | 'NETWORK' =>
  g.ecosystem_id !== null ? 'ECOSYSTEM' : g.corporation_id !== null ? 'CORPORATION' : 'NETWORK'

export class World {
  readonly chains: ChainR[]
  readonly items: Item[] = []
  readonly netHist: HistRow[] = []
  readonly ecoHist: HistRow[] = []
  // vs entry -> owner and the height it appeared
  readonly owner = new Map<string, { corporation: string; height: number }>()
  // policy address to corporation id
  readonly policy = new Map<string, string>()
  readonly heights: number[] = []
  readonly times: bigint[] = []
  readonly timeText: string[] = []
  readonly segStarts: number[] = []
  // heights where the gf state changed
  readonly changeHeights: number[] = []
  // GFV and GFD item heights, for `modified`
  readonly gfdModifiedAt = new Map<string, { h: number; time: string }[]>()
  readonly councilAccount: string
  private snaps: { h: number; s: State }[] = []
  private cur: State
  private seq = 0
  private rowSeq = 0
  private dirty = false

  constructor(chains: ChainR[]) {
    this.chains = chains
    this.cur = {
      gfv: {},
      gfd: {},
      acc: {},
      ngfVersions: [],
      ngfDeadline: null,
      corps: {},
      ecos: {},
      graceMin: '2592000s',
      documentFee: '0',
      vprId: '',
    }
    const council = chains[0].appState.group?.group_policies?.find((p: any) => String(p.group_id) === '1')
    this.councilAccount = council?.address ?? ''
    chains.forEach((c, i) => {
      this.segStarts.push(c.initialHeight)
      this.seed(c, i === 0)
      for (const b of c.blocks) {
        this.heights.push(b.height)
        this.times.push(b.ns)
        this.timeText.push(b.time)
        this.block(c, b)
        this.commit(b.height)
      }
    })
  }

  get firstHeight(): number {
    return this.heights[0]
  }
  get lastHeight(): number {
    return this.heights[this.heights.length - 1]
  }

  private commit(h: number): void {
    if (!this.dirty) return
    this.snaps.push({ h, s: clone(this.cur) })
    this.changeHeights.push(h)
    this.dirty = false
  }

  stateAt(h: number): State {
    let lo = 0
    let hi = this.snaps.length - 1
    let found = -1
    while (lo <= hi) {
      const mid = (lo + hi) >> 1
      if (this.snaps[mid].h <= h) {
        found = mid
        lo = mid + 1
      } else hi = mid - 1
    }
    if (found < 0) throw new Error(`no state at ${h}`)
    return this.snaps[found].s
  }

  index(h: number): number {
    const i = this.heights.indexOf(h)
    if (i < 0) throw new Error(`height ${h} is not in the recordings`)
    return i
  }
  ns(h: number): bigint {
    return this.times[this.index(h)]
  }
  timeOf(h: number): string {
    return this.timeText[this.index(h)]
  }

  // Index of the last block at or before t, -1 when none
  blockAtOrBefore(t: bigint): number {
    let lo = 0
    let hi = this.times.length - 1
    let found = -1
    while (lo <= hi) {
      const mid = (lo + hi) >> 1
      if (this.times[mid] <= t) {
        found = mid
        lo = mid + 1
      } else hi = mid - 1
    }
    return found
  }

  ownerAt(vs: string, h: number): string | undefined {
    const o = this.owner.get(vs)
    return o && o.height <= h ? o.corporation : undefined
  }

  entriesOf(corp: string, h: number): string[] {
    return [...this.owner.entries()]
      .filter(([, o]) => o.corporation === corp && o.height <= h)
      .map(([vs]) => vs)
      .sort((a, b) => Number(a) - Number(b))
  }

  // Seeding from genesis (first segment) or comparing an exported genesis (later segments)

  private push(i: Omit<Item, 'seq' | 'optional' | 'network' | 'restart' | 'previous'> & Partial<Item>): Item {
    const item: Item = { optional: [], previous: {}, network: false, restart: false, ...i, seq: this.seq++ } as Item
    this.items.push(item)
    return item
  }

  private genesisItem(c: ChainR, type: string, key: string, changes: Record<string, any>, opts: Partial<Item>): void {
    this.push({
      height: c.initialHeight,
      origin: 'GENESIS',
      time: c.genesisTime,
      tx_hash: null,
      msg_index: null,
      event: null,
      entity_type: type,
      entity_key: key,
      changes,
      corporation_id: null,
      vs_ids: [],
      ...opts,
    })
  }

  private seed(c: ChainR, first: boolean): void {
    const g = c.appState
    const h = c.initialHeight
    const gt = wholeSeconds(c.genesisTimeRaw)
    const s = this.cur
    // vs owners
    for (const v of g.vs?.verifiable_services ?? []) {
      if (!this.owner.has(String(v.id)))
        this.owner.set(String(v.id), { corporation: String(v.corporation_id), height: h })
    }
    s.graceMin = g.gf?.params?.gf_acceptance_grace_min ?? s.graceMin
    s.documentFee = g.gf?.params?.gf_document_creation_fee ?? s.documentFee
    s.vprId = g.gf?.network_governance?.vpr_id || s.vprId || c.chainId.replace(/-[1-9][0-9]*$/, '')
    // corporations and ecosystems
    for (const e of g.co?.corporations ?? []) {
      this.policy.set(e.policy_address, String(e.id))
      const known = s.corps[String(e.id)]
      if (known) continue
      s.corps[String(e.id)] = {
        id: String(e.id),
        language: e.language,
        created: e.created,
        created_height: h,
        active_version: Number(e.active_version),
        deadline: e.acceptance_deadline ?? null,
        accepted_ngf_version: Number(e.accepted_ngf_version),
        accepted: null,
        vs_id: String(e.vs_id),
      }
    }
    for (const e of g.ec?.ecosystems ?? []) {
      const known = s.ecos[String(e.id)]
      if (known) {
        known.deadline = e.acceptance_deadline ?? null
        known.active_version = Number(e.active_version)
        known.vs_id = String(e.vs_id)
        continue
      }
      s.ecos[String(e.id)] = {
        id: String(e.id),
        vs_id: String(e.vs_id),
        language: e.language,
        created: e.created,
        created_height: h,
        active_version: Number(e.active_version),
        deadline: e.acceptance_deadline ?? null,
      }
    }
    const gf = g.gf ?? {}
    const prevList = [...s.ngfVersions]
    const prevDeadline = s.ngfDeadline
    const ngfList: string[] = (gf.network_governance?.network_governance_framework_versions ?? []).map(String)
    const versions: any[] = gf.versions ?? []
    const subjectOfRow = (v: any) =>
      idOrNull(v.ecosystem_id) !== null ? 'e' : idOrNull(v.corporation_id) !== null ? 'c' : 'n'
    // GFVs
    const touched = new Set<string>()
    const deadlineBefore = new Map(Object.values(s.gfv).map((v) => [v.id, v.deadline]))
    for (const v of versions) {
      const id = String(v.id)
      const eco = idOrNull(v.ecosystem_id)
      const corp = idOrNull(v.corporation_id)
      const isFirstNgf = subjectOfRow(v) === 'n' && ngfList[0] === id
      const isCorpV1 = corp !== null && Number(v.version) === 1
      let created: string = v.created
      let active: string | null = v.active_since ?? null
      if (first && (isFirstNgf || isCorpV1)) {
        if (created === ZERO_TIME) created = gt
        if (active === null) active = gt
      }
      const stored: Gfv = {
        id,
        ecosystem_id: eco,
        corporation_id: corp,
        created,
        version: Number(v.version),
        active_since: active,
        deadline: null,
      }
      const known = s.gfv[id]
      const same =
        known &&
        known.ecosystem_id === stored.ecosystem_id &&
        known.corporation_id === stored.corporation_id &&
        known.created === stored.created &&
        known.version === stored.version &&
        known.active_since === stored.active_since
      if (known && same) continue
      s.gfv[id] = known ? { ...stored, deadline: known.deadline } : stored
      touched.add(id)
    }
    // the version in force of each subject takes the subject's deadline (G5)
    const inForceDeadline = (v: Gfv): string | null | undefined => {
      if (v.ecosystem_id !== null) {
        const e = s.ecos[v.ecosystem_id]
        return e && e.active_version === v.version ? e.deadline : undefined
      }
      if (v.corporation_id !== null) {
        const e = s.corps[v.corporation_id]
        return e && e.active_version === v.version ? e.deadline : undefined
      }
      return undefined
    }
    for (const v of Object.values(s.gfv)) {
      const d = inForceDeadline(v)
      if (d !== undefined && (first || d !== v.deadline)) v.deadline = d
    }
    s.ngfVersions = ngfList.length > 0 ? [...ngfList] : s.ngfVersions
    const ngfDeadline = gf.network_governance?.ngf_acceptance_deadline ?? null
    const lastActive = ngfInForce(s)
    if (lastActive && (first || ngfDeadline !== s.ngfDeadline)) lastActive.deadline = ngfDeadline
    // a restart writes a version item when the version differs, its deadline included
    for (const v of versions) {
      const row = s.gfv[String(v.id)]
      if (!touched.has(row.id) && row.deadline === deadlineBefore.get(row.id)) continue
      this.dirty = true
      this.genesisItemGfv(c, row, first)
    }
    // documents
    for (const d of gf.documents ?? []) {
      const id = String(d.id)
      const parent = s.gfv[String(d.gfv_id)]
      let created: string = d.created
      if (first && created === ZERO_TIME && parent) {
        const ngfFirst = subjectOfRow(parent) === 'n' && ngfList[0] === parent.id
        const corpV1 = parent.corporation_id !== null && parent.version === 1
        if (ngfFirst || corpV1) created = gt
      }
      const stored: Gfd = {
        id,
        gfv_id: String(d.gfv_id),
        created,
        language: d.language,
        url: d.url,
        digest_sri: d.digest_sri,
        modified: created,
        creation_fee: s.gfd[id]?.creation_fee ?? null,
      }
      const known = s.gfd[id]
      if (
        known &&
        known.gfv_id === stored.gfv_id &&
        known.created === stored.created &&
        known.language === stored.language &&
        known.url === stored.url &&
        known.digest_sri === stored.digest_sri
      ) {
        continue
      }
      s.gfd[id] = stored
      this.dirty = true
      this.genesisItem(
        c,
        'GOVERNANCE_FRAMEWORK_DOCUMENT',
        id,
        {
          id,
          gfv_id: stored.gfv_id,
          created,
          language: stored.language,
          url: stored.url,
          digest_sri: stored.digest_sri,
          ...(known ? {} : { creation_fee: stored.creation_fee }),
        },
        {
          vs_ids: this.gfvVsIds(s, s.gfv[stored.gfv_id], h),
          network: this.isNetwork(s.gfv[stored.gfv_id]),
          restart: !first,
        }
      )
    }
    // acceptances
    for (const a of gf.ecosystem_acceptances ?? []) {
      const key = `${a.ecosystem_id}/${a.corporation_id}`
      const stored = {
        ecosystem_id: String(a.ecosystem_id),
        corporation_id: String(a.corporation_id),
        version: Number(a.version),
        accepted: a.accepted,
      }
      const known = s.acc[key]
      if (known && known.version === stored.version && known.accepted === stored.accepted) continue
      s.acc[key] = { row: known ? known.row : this.rowSeq++, ...stored }
      this.dirty = true
      this.genesisItem(c, 'ECOSYSTEM_ACCEPTANCE', key, stored, {
        vs_ids: this.accVsIds(s, stored.ecosystem_id, stored.corporation_id, h),
        restart: !first,
      })
      this.ecoHist.push({
        height: h,
        origin: 'GENESIS',
        tx_hash: null,
        event: null,
        corporation_id: stored.corporation_id,
        ecosystem_id: stored.ecosystem_id,
        version: stored.version,
        accepted: stored.accepted,
      })
    }
    // network governance
    const ngfStored = { network_governance_framework_versions: [...ngfList], ngf_acceptance_deadline: ngfDeadline }
    if (first || JSON.stringify(ngfList) !== JSON.stringify(prevList) || ngfDeadline !== prevDeadline) {
      s.ngfDeadline = ngfDeadline
      this.genesisItem(c, 'NETWORK_GOVERNANCE', 'network', ngfStored, { network: true, restart: !first })
    }
    // NETWORK history rows of the corporations seeded now
    for (const e of g.co?.corporations ?? []) {
      const corp = s.corps[String(e.id)]
      if (corp.created_height !== h) continue
      this.netHist.push({
        height: h,
        origin: 'GENESIS',
        tx_hash: null,
        event: null,
        corporation_id: corp.id,
        ecosystem_id: null,
        version: corp.accepted_ngf_version,
        accepted: null,
      })
    }
    this.dirty = true
    this.commit(h)
  }

  private genesisItemGfv(c: ChainR, v: Gfv, first: boolean): void {
    this.genesisItem(
      c,
      'GOVERNANCE_FRAMEWORK_VERSION',
      v.id,
      {
        id: v.id,
        ecosystem_id: v.ecosystem_id,
        corporation_id: v.corporation_id,
        created: v.created,
        version: v.version,
        active_since: v.active_since,
        acceptance_deadline: v.deadline,
      },
      { vs_ids: this.gfvVsIds(this.cur, v, c.initialHeight), network: this.isNetwork(v), restart: !first }
    )
  }

  private isNetwork(v: Gfv | undefined): boolean {
    return v !== undefined && v.ecosystem_id === null && v.corporation_id === null
  }

  // Membership (L1399-1403)
  private gfvVsIds(s: State, v: Gfv | undefined, h: number): string[] {
    if (!v) return []
    if (v.ecosystem_id !== null) {
      const e = s.ecos[v.ecosystem_id]
      return e ? [e.vs_id] : []
    }
    if (v.corporation_id !== null) return this.entriesOf(v.corporation_id, h)
    return []
  }

  private accVsIds(s: State, eco: string, corp: string, h: number): string[] {
    const e = s.ecos[eco]
    const set = new Set<string>([...(e ? [e.vs_id] : []), ...this.entriesOf(corp, h)])
    return [...set].sort((a, b) => Number(a) - Number(b))
  }

  // Events

  private block(c: ChainR, b: BlockR): void {
    for (const l of located(b)) this.event(l, b)
  }

  private actingCorporation(l: Located): string | null {
    if (l.where === 'end') return null
    const body = messageOf(l).body
    const address = body.corporation || body.signer || body.authority
    return (address && this.policy.get(address)) || null
  }

  private evItem(l: Located, b: BlockR, type: string, key: string, extra: Partial<Item>): Item {
    const a = l.ev.attrs
    return this.push({
      height: b.height,
      origin: l.where === 'end' ? 'END_BLOCK' : a.msg !== undefined ? 'PROPOSAL' : 'TX',
      time: b.time,
      tx_hash: l.tx?.hash ?? null,
      msg_index: l.ev.msgIndex,
      event: { module: l.ev.module as string, type: l.ev.type },
      entity_type: type,
      entity_key: key,
      changes: {},
      // L961: the corporation the message names, or whose policy signs it
      corporation_id: this.actingCorporation(l),
      vs_ids: [],
      ...extra,
    })
  }

  private isProposal(l: Located): boolean {
    return l.ev.attrs.msg !== undefined
  }

  private event(l: Located, b: BlockR): void {
    const a = l.ev.attrs
    const key = `${l.ev.module}/${l.ev.type}`
    const s = this.cur
    const h = b.height
    const bt = wholeSeconds(b.timeRaw)
    switch (key) {
      case 'vs/register_verifiable_service':
        this.owner.set(a.vs_id, { corporation: a.corporation_id, height: h })
        return
      case 'co/create_corporation': {
        const body = messageOf(l).body
        this.owner.set(a.vs_id, { corporation: a.corporation_id, height: h })
        this.policy.set(a.policy_address, a.corporation_id)
        s.corps[a.corporation_id] = {
          id: a.corporation_id,
          language: body.language,
          created: a.now,
          created_height: h,
          active_version: 1,
          deadline: null,
          accepted_ngf_version: Number(a.accepted_ngf_version),
          accepted: a.now,
          vs_id: a.vs_id,
        }
        this.newVersion(
          l,
          b,
          a.gfv_id,
          a.gfd_id,
          { ecosystem_id: null, corporation_id: a.corporation_id },
          body,
          bt,
          true
        )
        this.netHist.push({
          height: h,
          origin: this.isProposal(l) ? 'PROPOSAL' : 'TX',
          tx_hash: l.tx?.hash ?? null,
          event: l.ev.type,
          corporation_id: a.corporation_id,
          ecosystem_id: null,
          version: Number(a.accepted_ngf_version),
          accepted: a.now,
        })
        this.dirty = true
        return
      }
      case 'co/update_corporation':
        if (s.corps[a.corporation_id]) {
          s.corps[a.corporation_id].vs_id = a.vs_id
          this.dirty = true
        }
        return
      case 'ec/create_ecosystem': {
        const body = messageOf(l).body
        s.ecos[a.ecosystem_id] = {
          id: a.ecosystem_id,
          vs_id: String(body.vs_id),
          language: body.language,
          created: a.now,
          created_height: h,
          active_version: 1,
          deadline: null,
        }
        this.newVersion(
          l,
          b,
          a.gfv_id,
          a.gfd_id,
          { ecosystem_id: a.ecosystem_id, corporation_id: null },
          body,
          bt,
          true
        )
        this.dirty = true
        return
      }
      case 'ec/update_ecosystem':
        s.ecos[a.ecosystem_id].vs_id = a.vs_id
        this.dirty = true
        return
      case 'gf/add_governance_framework_document':
        this.add(l, b, bt)
        return
      case 'gf/increase_active_governance_framework_version':
        this.increase(l, b)
        return
      case 'gf/accept_governance_framework_version':
        this.accept(l, b)
        return
      case 'gf/update_module_parameters': {
        const msg = JSON.parse(a.msg)
        const keys: string[] = msg.keys ?? []
        if ((keys.length === 0 || keys.includes('gf_acceptance_grace_min')) && msg.params?.gf_acceptance_grace_min) {
          s.graceMin = msg.params.gf_acceptance_grace_min
          this.dirty = true
        }
        if (keys.length === 0 || keys.includes('gf_document_creation_fee')) {
          s.documentFee = msg.params?.gf_document_creation_fee ?? s.documentFee
          this.dirty = true
        }
      }
    }
  }

  // Version 1 of a new corporation or ecosystem and its document, created by a parent event with no gf event
  private newVersion(
    l: Located,
    b: BlockR,
    gfv: string,
    gfd: string,
    owner: { ecosystem_id: string | null; corporation_id: string | null },
    body: any,
    bt: string,
    withItems: boolean
  ): void {
    const s = this.cur
    const v: Gfv = { id: gfv, ...owner, created: bt, version: 1, active_since: bt, deadline: null }
    s.gfv[gfv] = v
    s.gfd[gfd] = {
      id: gfd,
      gfv_id: gfv,
      created: bt,
      language: body.language,
      url: body.doc_url,
      digest_sri: body.doc_digest_sri,
      modified: bt,
      creation_fee: null,
    }
    if (!withItems) return
    const vs = this.gfvVsIds(s, v, b.height)
    this.evItem(l, b, 'GOVERNANCE_FRAMEWORK_VERSION', gfv, {
      changes: {
        ecosystem_id: v.ecosystem_id,
        corporation_id: v.corporation_id,
        created: bt,
        version: 1,
        active_since: bt,
        acceptance_deadline: null,
      },
      optional: ['id'],
      vs_ids: vs,
    })
    this.evItem(l, b, 'GOVERNANCE_FRAMEWORK_DOCUMENT', gfd, {
      changes: {
        gfv_id: gfv,
        created: bt,
        language: body.language,
        url: body.doc_url,
        digest_sri: body.doc_digest_sri,
        creation_fee: null,
      },
      optional: ['id', 'modified'],
      vs_ids: vs,
    })
  }

  private add(l: Located, b: BlockR, bt: string): void {
    const a = l.ev.attrs
    const s = this.cur
    const body = messageOf(l).body
    const network = body.network === true || a.corporation_id === undefined
    let g = s.gfv[a.gfv_id]
    const listBefore = [...s.ngfVersions]
    const items: Item[] = []
    if (!g) {
      const eco = body.ecosystem_id && String(body.ecosystem_id) !== '0' ? String(body.ecosystem_id) : null
      g = {
        id: a.gfv_id,
        ecosystem_id: network ? null : eco,
        corporation_id: network || eco !== null ? null : a.corporation_id,
        created: bt,
        version: Number(body.version),
        active_since: null,
        deadline: null,
      }
      s.gfv[a.gfv_id] = g
      if (network) s.ngfVersions.push(a.gfv_id)
      items.push(
        this.evItem(l, b, 'GOVERNANCE_FRAMEWORK_VERSION', a.gfv_id, {
          changes: {
            ecosystem_id: g.ecosystem_id,
            corporation_id: g.corporation_id,
            created: bt,
            version: g.version,
            active_since: null,
            acceptance_deadline: null,
          },
          optional: ['id'],
          network,
        })
      )
    }
    const existing = s.gfd[a.gfd_id]
    let gfdItem: Item
    if (!existing) {
      s.gfd[a.gfd_id] = {
        id: a.gfd_id,
        gfv_id: a.gfv_id,
        created: bt,
        language: body.doc_language,
        url: body.doc_url,
        digest_sri: body.doc_digest_sri,
        // block time of the add that set the url and digest (spec L2125), sub-second
        modified: b.time,
        creation_fee: { denom: 'uvna', amount: a.creation_fee },
      }
      gfdItem = this.evItem(l, b, 'GOVERNANCE_FRAMEWORK_DOCUMENT', a.gfd_id, {
        changes: {
          gfv_id: a.gfv_id,
          created: bt,
          language: body.doc_language,
          url: body.doc_url,
          digest_sri: body.doc_digest_sri,
          creation_fee: s.gfd[a.gfd_id].creation_fee,
        },
        optional: ['id', 'modified'],
        network,
      })
    } else {
      const before = { url: existing.url, digest_sri: existing.digest_sri, modified: existing.modified }
      existing.url = body.doc_url
      existing.digest_sri = body.doc_digest_sri
      existing.modified = b.time
      gfdItem = this.evItem(l, b, 'GOVERNANCE_FRAMEWORK_DOCUMENT', a.gfd_id, {
        changes: { url: body.doc_url, digest_sri: body.doc_digest_sri, modified: b.time },
        previous: before,
        network,
      })
    }
    items.push(gfdItem)
    if (network) {
      items.push(
        this.evItem(l, b, 'NETWORK_GOVERNANCE', 'network', {
          changes: items.some((i) => i.entity_type === 'GOVERNANCE_FRAMEWORK_VERSION')
            ? { network_governance_framework_versions: [...s.ngfVersions] }
            : {},
          previous: items.some((i) => i.entity_type === 'GOVERNANCE_FRAMEWORK_VERSION')
            ? { network_governance_framework_versions: listBefore }
            : {},
          network: true,
        })
      )
    }
    const vs = this.gfvVsIds(s, g, b.height)
    for (const i of items) {
      i.vs_ids = i.entity_type === 'NETWORK_GOVERNANCE' ? [] : vs
      i.network = network
      if (network) i.corporation_id = null
    }
    this.dirty = true
  }

  private increase(l: Located, b: BlockR): void {
    const a = l.ev.attrs
    const s = this.cur
    const g = s.gfv[a.gfv_id]
    const network = a.network === 'true'
    const before = { active_since: g.active_since, deadline: g.deadline }
    g.active_since = a.active_since
    g.deadline = a.acceptance_deadline ?? null
    const changed = g.deadline !== before.deadline
    const gi = this.evItem(l, b, 'GOVERNANCE_FRAMEWORK_VERSION', a.gfv_id, {
      changes: { active_since: a.active_since, ...(changed ? { acceptance_deadline: g.deadline } : {}) },
      previous: { active_since: before.active_since, ...(changed ? { acceptance_deadline: before.deadline } : {}) },
      network,
    })
    if (network) {
      const prev = s.ngfDeadline
      s.ngfDeadline = a.acceptance_deadline ?? null
      this.evItem(l, b, 'NETWORK_GOVERNANCE', 'network', {
        changes: { ngf_acceptance_deadline: s.ngfDeadline },
        previous: { ngf_acceptance_deadline: prev },
        network: true,
      })
      gi.corporation_id = null
      const ng = this.items[this.items.length - 1]
      ng.corporation_id = null
    } else if (a.ecosystem_id !== undefined) {
      const e = s.ecos[a.ecosystem_id]
      const prev = { active_version: e.active_version, acceptance_deadline: e.deadline }
      e.active_version = Number(a.version)
      e.deadline = a.acceptance_deadline ?? null
      gi.vs_ids = [e.vs_id]
      this.evItem(l, b, 'ECOSYSTEM', a.ecosystem_id, {
        changes: { active_version: e.active_version, acceptance_deadline: e.deadline, modified: b.time },
        previous: prev,
        vs_ids: [e.vs_id],
      })
    } else {
      const e = s.corps[a.corporation_id]
      const prev = { active_version: e.active_version, acceptance_deadline: e.deadline }
      e.active_version = Number(a.version)
      e.deadline = a.acceptance_deadline ?? null
      const vs = this.entriesOf(a.corporation_id, b.height)
      gi.vs_ids = vs
      this.evItem(l, b, 'CORPORATION', a.corporation_id, {
        changes: { active_version: e.active_version, acceptance_deadline: e.deadline, modified: b.time },
        previous: prev,
        vs_ids: vs,
      })
    }
    this.dirty = true
  }

  private accept(l: Located, b: BlockR): void {
    const a = l.ev.attrs
    const s = this.cur
    const origin = this.isProposal(l) ? 'PROPOSAL' : 'TX'
    if (a.network === 'true') {
      const corp = s.corps[a.corporation_id]
      const prev = corp.accepted_ngf_version
      corp.accepted_ngf_version = Number(a.version)
      corp.accepted = a.now
      this.evItem(l, b, 'CORPORATION', a.corporation_id, {
        changes: { accepted_ngf_version: corp.accepted_ngf_version, modified: b.time },
        previous: { accepted_ngf_version: prev },
        vs_ids: this.entriesOf(a.corporation_id, b.height),
      })
      this.netHist.push({
        height: b.height,
        origin,
        tx_hash: l.tx?.hash ?? null,
        event: l.ev.type,
        corporation_id: a.corporation_id,
        ecosystem_id: null,
        version: Number(a.version),
        accepted: a.now,
      })
    } else {
      const key = `${a.ecosystem_id}/${a.corporation_id}`
      const known = s.acc[key]
      const prev = known ? { version: known.version, accepted: known.accepted } : {}
      s.acc[key] = {
        row: known ? known.row : this.rowSeq++,
        ecosystem_id: a.ecosystem_id,
        corporation_id: a.corporation_id,
        version: Number(a.version),
        accepted: a.now,
      }
      const changes = known
        ? { version: Number(a.version), accepted: a.now }
        : {
            ecosystem_id: a.ecosystem_id,
            corporation_id: a.corporation_id,
            version: Number(a.version),
            accepted: a.now,
          }
      this.evItem(l, b, 'ECOSYSTEM_ACCEPTANCE', key, {
        changes,
        previous: prev,
        optional: known ? [] : ['id'],
        vs_ids: this.accVsIds(s, a.ecosystem_id, a.corporation_id, b.height),
      })
      this.ecoHist.push({
        height: b.height,
        origin,
        tx_hash: l.tx?.hash ?? null,
        event: l.ev.type,
        corporation_id: a.corporation_id,
        ecosystem_id: a.ecosystem_id,
        version: Number(a.version),
        accepted: a.now,
      })
    }
    this.dirty = true
  }

  // Views at a block

  corporationIdsOf(i: Item): string[] {
    const set = new Set<string>()
    if (i.corporation_id !== null) set.add(i.corporation_id)
    for (const vs of i.vs_ids) {
      const o = this.ownerAt(vs, i.height)
      if (o !== undefined) set.add(o)
    }
    return [...set].sort((x, y) => Number(x) - Number(y))
  }

  ecoExists(id: string, h: number): Eco | undefined {
    const e = this.stateAt(h).ecos[id]
    return e && e.created_height <= h ? e : undefined
  }

  corpExists(id: string, h: number): Corp | undefined {
    const e = this.stateAt(h).corps[id]
    return e && e.created_height <= h ? e : undefined
  }

  // The documents of a version in the order of the response
  docsOf(s: State, gfvId: string): Gfd[] {
    return Object.values(s.gfd)
      .filter((d) => d.gfv_id === gfvId)
      .sort((x, y) =>
        fold(x.language) < fold(y.language) ? -1 : fold(x.language) > fold(y.language) ? 1 : Number(x.id) - Number(y.id)
      )
  }

  // preferred_language: this language, else the owner's, else the earliest; the earliest of several matches
  selectDocs(docs: Gfd[], pref: string | undefined, ownerLanguage: string | null): Gfd[] {
    if (pref === undefined || docs.length === 0) return docs
    const earliest = (list: Gfd[]) =>
      [...list].sort((x, y) =>
        parseNs(x.created) < parseNs(y.created)
          ? -1
          : parseNs(x.created) > parseNs(y.created)
            ? 1
            : Number(x.id) - Number(y.id)
      )[0]
    const match = (lang: string) => docs.filter((d) => fold(d.language) === fold(lang))
    const m1 = match(pref)
    if (m1.length > 0) return [earliest(m1)]
    if (ownerLanguage !== null) {
      const m2 = match(ownerLanguage)
      if (m2.length > 0) return [earliest(m2)]
    }
    return [earliest(docs)]
  }

  ownerLanguage(s: State, g: Gfv, h: number): string | null {
    if (g.ecosystem_id !== null)
      return this.ecoExists(g.ecosystem_id, h)?.language ?? s.ecos[g.ecosystem_id]?.language ?? null
    if (g.corporation_id !== null) return s.corps[g.corporation_id]?.language ?? null
    return null
  }

  // The versions of a subject in version order
  versionsOf(s: State, subject: { ecosystem?: string; corporation?: string; network?: boolean }): Gfv[] {
    if (subject.network) return s.ngfVersions.map((id) => s.gfv[id])
    return Object.values(s.gfv)
      .filter((v) =>
        subject.ecosystem !== undefined
          ? v.ecosystem_id === subject.ecosystem
          : v.corporation_id === subject.corporation
      )
      .sort((x, y) => x.version - y.version)
  }

  inForce(s: State, g: Gfv): boolean {
    if (g.ecosystem_id !== null) return s.ecos[g.ecosystem_id]?.active_version === g.version
    if (g.corporation_id !== null) return s.corps[g.corporation_id]?.active_version === g.version
    return ngfInForce(s)?.id === g.id
  }

  inForceUntil(s: State, g: Gfv): string | null {
    if (g.active_since === null) return null
    const siblings =
      g.ecosystem_id !== null
        ? this.versionsOf(s, { ecosystem: g.ecosystem_id })
        : g.corporation_id !== null
          ? this.versionsOf(s, { corporation: g.corporation_id })
          : this.versionsOf(s, { network: true })
    const next = siblings.find((v) => v.version > g.version && v.active_since !== null)
    return next ? (next.active_since as string) : null
  }

  // GovernanceFrameworkVersion as GF-QRY-1 returns it
  gfvJson(h: number, id: string, pref?: string): any | undefined {
    const s = this.stateAt(h)
    const g = s.gfv[id]
    if (!g) return undefined
    const docs = this.selectDocs(this.docsOf(s, id), pref, this.ownerLanguage(s, g, h))
    return {
      id: g.id,
      ecosystem_id: g.ecosystem_id,
      corporation_id: g.corporation_id,
      created: g.created,
      version: g.version,
      active_since: g.active_since,
      documents: docs.map((d) => ({
        id: d.id,
        gfv_id: d.gfv_id,
        created: d.created,
        language: d.language,
        url: d.url,
        digest_sri: d.digest_sri,
        modified: d.modified,
        creation_fee: d.creation_fee,
      })),
      subject: subjectOf(g),
      acceptance_deadline: g.deadline,
      in_force: this.inForce(s, g),
      in_force_until: this.inForceUntil(s, g),
    }
  }

  // The versions a subject lists, in the response order of `sort`
  listJson(
    h: number,
    subject: { ecosystem?: string; corporation?: string; network?: boolean },
    opts: { activeOnly?: boolean; pref?: string } = {}
  ): any[] {
    const s = this.stateAt(h)
    let list = this.versionsOf(s, subject)
    if (opts.activeOnly) list = list.filter((g) => this.inForce(s, g))
    return list.map((g) => this.gfvJson(h, g.id, opts.pref))
  }

  // versions per gf_data of a corporation or ecosystem
  versionsData(
    h: number,
    subject: { ecosystem?: string; corporation?: string },
    mode: 'NONE' | 'ACTIVE_ONLY' | 'ALL',
    pref?: string
  ): any[] | undefined {
    if (mode === 'NONE') return undefined
    return this.listJson(h, subject, { activeOnly: mode === 'ACTIVE_ONLY', pref })
  }

  ngfParams(h: number): any {
    const s = this.stateAt(h)
    return {
      params: { gf_acceptance_grace_min: s.graceMin, gf_document_creation_fee: s.documentFee },
      vpr_id: s.vprId,
      council_account: this.councilAccount,
      network_governance_framework_versions: [...s.ngfVersions],
      ngf_acceptance_deadline: s.ngfDeadline,
      ngf_version: ngfInForce(s)?.version ?? 0,
      block_height: String(h),
    }
  }

  // GF-QRY-3
  acceptanceJson(h: number, eco: string, corp: string): any | undefined {
    const s = this.stateAt(h)
    const a = s.acc[`${eco}/${corp}`]
    const e = this.ecoExists(eco, h)
    if (!a || !e) return undefined
    const current = a.version === e.active_version
    return {
      ecosystem_id: eco,
      corporation_id: corp,
      version: a.version,
      accepted: a.accepted,
      version_in_force: e.active_version,
      current,
      in_grace: !current && e.deadline !== null && this.ns(h) < parseNs(e.deadline),
    }
  }

  // counts for the Ecosystem object
  ecoCounts(h: number, eco: string): { acceptances: number; acceptances_current: number } {
    const s = this.stateAt(h)
    const e = s.ecos[eco]
    const rows = Object.values(s.acc).filter((a) => a.ecosystem_id === eco)
    return { acceptances: rows.length, acceptances_current: rows.filter((a) => a.version === e.active_version).length }
  }

  // Corporation fields of M3b
  corpFields(
    h: number,
    id: string
  ): {
    active_version: number
    acceptance_deadline: string | null
    accepted_ngf_version: number
    ngf_pending: boolean
    ngf_in_grace: boolean
  } {
    const s = this.stateAt(h)
    const c = s.corps[id]
    const force = ngfInForce(s)
    const pending = c.accepted_ngf_version !== force?.version
    return {
      active_version: c.active_version,
      acceptance_deadline: c.deadline,
      accepted_ngf_version: c.accepted_ngf_version,
      ngf_pending: pending,
      ngf_in_grace: pending && s.ngfDeadline !== null && this.ns(h) < parseNs(s.ngfDeadline),
    }
  }

  // GF-QRY-4 current state
  netRows(h: number): any[] {
    const s = this.stateAt(h)
    const force = ngfInForce(s)
    return Object.values(s.corps)
      .filter((c) => c.created_height <= h)
      .sort((x, y) => Number(x.id) - Number(y.id))
      .map((c) => {
        const current = c.accepted_ngf_version === force?.version
        return {
          id: c.id,
          kind: 'NETWORK',
          ecosystem_id: null,
          corporation_id: c.id,
          delegate: null,
          version: c.accepted_ngf_version,
          accepted: c.accepted,
          version_in_force: force?.version ?? null,
          current,
          in_grace: !current && s.ngfDeadline !== null && this.ns(h) < parseNs(s.ngfDeadline),
          // null on a current-state row, filled on history rows (L2237)
          height: null,
          tx_hash: null,
          activity_id: null,
        }
      })
  }

  ecoRows(h: number): any[] {
    const s = this.stateAt(h)
    return Object.values(s.acc)
      .filter((a) => this.ecoExists(a.ecosystem_id, h))
      .sort((x, y) => x.row - y.row)
      .map((a) => {
        const e = s.ecos[a.ecosystem_id]
        const current = a.version === e.active_version
        return {
          rank: a.row,
          kind: 'ECOSYSTEM',
          ecosystem_id: a.ecosystem_id,
          corporation_id: a.corporation_id,
          delegate: null,
          version: a.version,
          accepted: a.accepted,
          version_in_force: e.active_version,
          current,
          in_grace: !current && e.deadline !== null && this.ns(h) < parseNs(e.deadline),
          height: null,
          tx_hash: null,
          activity_id: null,
        }
      })
  }

  // GF-QRY-6
  check(
    respH: number,
    eco: string,
    corp: string,
    at?: string
  ): { status: 200; body: any } | { status: 400 | 404; body?: undefined } {
    const respNs = this.ns(respH)
    let t: bigint
    let atText: string
    if (at === undefined) {
      t = respNs
      atText = this.timeOf(respH)
    } else {
      t = (parseNs(at) / 1_000_000_000n) * 1_000_000_000n
      if (t > respNs) return { status: 400 }
      atText = renderNs(t)
    }
    const idx = this.blockAtOrBefore(t)
    if (idx < 0) return { status: 404 }
    const H = this.heights[idx]
    const s = this.stateAt(H)
    const e = this.ecoExists(eco, H)
    const c = this.corpExists(corp, H)
    if (!e || !c) return { status: 404 }
    const controller = this.ownerAt(e.vs_id, H) ?? null
    const gfv = Object.values(s.gfv).find((v) => v.ecosystem_id === eco && v.version === e.active_version)
    if (!gfv) return { status: 404 }
    const isController = controller === corp
    const acc = s.acc[`${eco}/${corp}`]
    const accepted = acc !== undefined && acc.version === e.active_version
    const deadline = gfv.deadline
    const inGrace = !accepted && acc !== undefined && deadline !== null && t < parseNs(deadline)
    const passes = isController || accepted || inGrace
    return {
      status: 200,
      body: {
        ecosystem_id: eco,
        corporation_id: corp,
        at: atText,
        evaluated_height: String(H),
        controller_corporation_id: controller,
        is_controller: isController,
        version_in_force: e.active_version,
        version_in_force_gfv_id: gfv.id,
        active_since: gfv.active_since,
        acceptance_deadline: deadline,
        accepted_version: acc ? acc.version : null,
        accepted_at: acc ? acc.accepted : null,
        accepted,
        in_grace: inGrace,
        passes,
        block_height: String(respH),
      },
    }
  }

  // Items of the M3b entity types of one block, plus the CORPORATION and ECOSYSTEM items of gf events
  itemsAt(h: number): Item[] {
    return this.items.filter((i) => i.height === h)
  }
}

export function ngfInForce(s: State): Gfv | undefined {
  let out: Gfv | undefined
  for (const id of s.ngfVersions) {
    const v = s.gfv[id]
    if (v && v.active_since !== null) out = v
  }
  return out
}

// The types whose items belong to M3b
export const M3B_TYPES = [
  'GOVERNANCE_FRAMEWORK_VERSION',
  'GOVERNANCE_FRAMEWORK_DOCUMENT',
  'ECOSYSTEM_ACCEPTANCE',
  'NETWORK_GOVERNANCE',
]

// Items an M3b handler writes: the four types, and the CORPORATION and ECOSYSTEM items of gf events
export const isM3bItem = (i: Item): boolean =>
  M3B_TYPES.includes(i.entity_type) ||
  (i.event?.module === 'gf' && (i.entity_type === 'CORPORATION' || i.entity_type === 'ECOSYSTEM'))

export { addSeconds }
