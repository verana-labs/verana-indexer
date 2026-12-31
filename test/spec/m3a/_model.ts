// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The expected state of ecosystems, credential schemas, exchange rates and their authorizations, and the expected
// ActivityItems of their histories, built from the recordings by the rules of the spec. No src/ import.

import { digestSri, ecsKindOf, jsonSchemaId, keepId, withId } from './_jcs'
import {
  addSeconds,
  type BlockR,
  type ChainR,
  CREDENTIAL_ANCHORING,
  CREDENTIAL_FORMAT,
  durationSeconds,
  HOLDER_MODE,
  ISSUER_MODE,
  jattr,
  type Located,
  located,
  MSG_TYPE,
  messageOf,
  msgName,
  PRESENTATION_MODE,
  PRICING_ASSET_TYPE,
  parseNs,
  renderNs,
  SUBJECT_KIND,
  VERIFIER_MODE,
  wholeSeconds,
} from './_recording'

export interface Coin {
  denom: string
  amount: string
}

export interface HistRow {
  ecosystem_id: string
  vs_id: string
  from: string
  from_height: string
  until: string | null
  until_height: string | null
  transition_until: string | null
}

export interface Eco {
  id: string
  vs_id: string
  created: string
  archived: boolean
  language: string
  active_version: number
  acceptance_deadline: string | null
  creation_fee: Coin | null
  archived_at: string | null
  history: HistRow[]
}

export interface Schema {
  id: string
  ecosystem_id: string
  created: string
  archived: boolean
  json_schema: string
  issuer_grantor_accreditation_validity_period: number
  verifier_grantor_accreditation_validity_period: number
  issuer_accreditation_validity_period: number
  verifier_accreditation_validity_period: number
  holder_accreditation_validity_period: number
  issuer_onboarding_mode: string
  verifier_onboarding_mode: string
  verifier_credential_schema_ids: string[]
  holder_onboarding_mode: string
  subject_kind: string
  presentation_mode: string
  credential_format: string
  credential_anchoring: string
  presentation_validity_period: string
  pricing_asset_type: string
  pricing_asset: string
  digest_algorithm: string
  root_accreditation_ids: string[]
  json_schema_id: string
  title: string
  description: string
  json_schema_digest_sri: string
  ecs_kind: string | null
  archived_at: string | null
  creation_fee: Coin | null
}

export interface Rate {
  id: string
  base_asset_type: string
  base_asset: string
  quote_asset_type: string
  quote_asset: string
  rate: string
  rate_scale: number
  anchor_rate: string
  anchor_epoch: string
  validity_duration: string
  expires: string
  state: boolean
  updated: string
  last_feeder: string | null
  created_at: string
  created_height: string
  // the `expires` value an expiry item was produced for (or that was already reached at seeding)
  marked: string | null
}

export interface Auth {
  id: string
  xr_id: string
  feeder: string
  expiration: string
  min_interval: string
  max_deviation_bps: number
  granted_at: string
  granted_height: string
  last_update_at: string | null
  last_update_height: string | null
  deleted: boolean
  deleted_at: string | null
  deleted_height: string | null
  swept_height: string | null
  end_reason: string | null
  deleted_tx_hash: string | null
}

export interface VidRow {
  vs_id: string
  vid: string
  acquired_at: string
  acquired_height: number
  replaced_at: string | null
  replaced_height: number | null
  transition_until: string | null
}

// An expected ActivityItem. `changes` null: the content is not checked (fields of a later milestone)
export interface Item {
  seq: number
  height: number
  origin: 'TX' | 'PROPOSAL' | 'END_BLOCK' | 'GENESIS'
  time: string
  tx_hash: string | null
  msg_index: number | null
  proposal_id: string | null
  msg: string | null
  msg_type_url: string | null
  msg_type: string | null
  message: any | null
  signer: string | null
  corporation_id: string | null
  event: { module: string; type: string } | null
  attributes: Record<string, string>
  entity_type: string
  entity_key: string
  changes: Record<string, any> | null
  previous: Record<string, any>
  // vs entries the item links to, evaluated when it was produced
  vs_ids: string[]
  network: boolean
  // later milestones add items to the same history; the item belongs to M3a
  restart: boolean
}

interface Ver<T> {
  h: number
  s: T
}

const clone = <T>(v: T): T => JSON.parse(JSON.stringify(v))

function atVer<T>(list: Ver<T>[] | undefined, h: number): T | undefined {
  if (!list) return undefined
  let out: T | undefined
  for (const v of list) {
    if (v.h > h) break
    out = v.s
  }
  return out
}

const assetType = (v: any): string => (typeof v === 'number' ? PRICING_ASSET_TYPE[v] : String(v))

export interface WorldOptions {
  // `vpr_id` when the genesis states none: the chain id of the first segment without its -<n> ending
  vprId?: string
  // time of the first block of the first segment is used for nothing; kept for symmetry
}

export const UVNA = 'uvna'

export class World {
  readonly chains: ChainR[]
  readonly vpr: string
  readonly items: Item[] = []
  // vs and co
  readonly owner = new Map<string, string>()
  readonly policy = new Map<string, string>()
  readonly rows: VidRow[] = []
  // ec, cs, xr versions
  readonly ecos = new Map<string, Ver<Eco>[]>()
  readonly schemas = new Map<string, Ver<Schema>[]>()
  readonly rates = new Map<string, Ver<Rate>[]>()
  readonly auths: { row: Auth; versions: Ver<Auth>[] }[] = []
  // gf increases of ecosystems
  readonly increases = new Map<string, { height: number; version: number; acceptance_deadline: string }[]>()
  readonly times = new Map<number, bigint>()
  readonly timeText = new Map<number, string>()
  firstHeight = 0
  lastHeight = 0
  private seq = 0
  private authRowSeq = 0
  // item index per entity, for `modified`
  private readonly modifiedAt = new Map<string, { h: number; time: string }[]>()

  constructor(chains: ChainR[], opts: WorldOptions = {}) {
    this.chains = chains
    this.vpr =
      opts.vprId ??
      (chains[0].appState.gf?.network_governance?.vpr_id || chains[0].chainId.replace(/-[1-9][0-9]*$/, ''))
    this.firstHeight = chains[0].initialHeight
    this.lastHeight = chains[chains.length - 1].lastHeight
    chains.forEach((c, i) => {
      this.seed(c, i === 0)
      for (const b of c.blocks) {
        this.times.set(b.height, b.ns)
        this.timeText.set(b.height, b.time)
        this.block(c, b)
      }
    })
  }

  // Time of a block (nanoseconds) and its rendering
  ns(h: number): bigint {
    const t = this.times.get(h)
    if (t === undefined) throw new Error(`height ${h} is not in the recordings`)
    return t
  }
  timeOf(h: number): string {
    const t = this.timeText.get(h)
    if (t === undefined) throw new Error(`height ${h} is not in the recordings`)
    return t
  }

  // Accessors

  ownerOf(vsId: string): string | undefined {
    return this.owner.get(vsId)
  }

  vidRowsAt(vsId: string, h: number): VidRow[] {
    return this.rows
      .filter((r) => r.vs_id === vsId && r.acquired_height <= h)
      .map((r) =>
        r.replaced_height !== null && r.replaced_height <= h
          ? r
          : { ...r, replaced_at: null, replaced_height: null, transition_until: null }
      )
  }

  vidAt(vsId: string, h: number): string | null {
    const open = this.vidRowsAt(vsId, h).filter((r) => r.replaced_at === null)
    return open.length === 0 ? null : open[open.length - 1].vid
  }

  // Identifiers that match an entry at time T (current, and former within their window)
  vidsAt(vsId: string, h: number, t: bigint): string[] {
    const out = new Set<string>()
    for (const r of this.vidRowsAt(vsId, h)) {
      if (r.replaced_at === null) out.add(r.vid)
      else if (parseNs(r.replaced_at) <= t && t < parseNs(r.transition_until as string)) out.add(r.vid)
    }
    return [...out]
  }

  ecoAt(id: string, h: number): Eco | undefined {
    return atVer(this.ecos.get(id), h)
  }
  schemaAt(id: string, h: number): Schema | undefined {
    return atVer(this.schemas.get(id), h)
  }
  rateAt(id: string, h: number): Rate | undefined {
    return atVer(this.rates.get(id), h)
  }
  ecoIds(): string[] {
    return [...this.ecos.keys()].sort((a, b) => Number(a) - Number(b))
  }
  schemaIds(): string[] {
    return [...this.schemas.keys()].sort((a, b) => Number(a) - Number(b))
  }
  rateIds(): string[] {
    return [...this.rates.keys()].sort((a, b) => Number(a) - Number(b))
  }
  authRowsAt(h: number): Auth[] {
    const out: Auth[] = []
    for (const a of this.auths) {
      const s = atVer(a.versions, h)
      if (s) out.push(s)
    }
    return out
  }

  // `modified` of an entity: block time of its latest item at or before h
  modifiedOf(type: string, key: string, h: number): string | null {
    const list = this.modifiedAt.get(`${type}/${key}`) ?? []
    let out: string | null = null
    for (const m of list) {
      if (m.h > h) break
      out = m.time
    }
    return out
  }

  // Items

  itemsOf(type: string, key: string): Item[] {
    return this.items.filter((i) => i.entity_type === type && i.entity_key === key)
  }

  private push(i: Omit<Item, 'seq' | 'network' | 'restart'> & Partial<Item>): Item {
    const item: Item = { network: false, restart: false, ...i, seq: this.seq++ } as Item
    this.items.push(item)
    const list = this.modifiedAt.get(`${item.entity_type}/${item.entity_key}`) ?? []
    list.push({ h: item.height, time: item.time })
    this.modifiedAt.set(`${item.entity_type}/${item.entity_key}`, list)
    return item
  }

  private setEco(id: string, h: number, s: Eco): void {
    const list = this.ecos.get(id) ?? []
    list.push({ h, s: clone(s) })
    this.ecos.set(id, list)
  }
  private setSchema(id: string, h: number, s: Schema): void {
    const list = this.schemas.get(id) ?? []
    list.push({ h, s: clone(s) })
    this.schemas.set(id, list)
  }
  private setRate(id: string, h: number, s: Rate): void {
    const list = this.rates.get(id) ?? []
    list.push({ h, s: clone(s) })
    this.rates.set(id, list)
  }
  private setAuth(row: { row: Auth; versions: Ver<Auth>[] }, h: number): void {
    row.versions.push({ h, s: clone(row.row) })
  }

  // The stored fields of an ecosystem as GENESIS and create items carry them
  ecoStored(e: Eco): Record<string, any> {
    return {
      id: e.id,
      vs_id: e.vs_id,
      created: e.created,
      archived: e.archived,
      language: e.language,
      active_version: e.active_version,
      acceptance_deadline: e.acceptance_deadline,
    }
  }

  // GENESIS items carry the full state of the entity and the item's own `modified` (L966, A6)
  ecoGenesis(e: Eco): Record<string, any> {
    return { ...this.ecoStored(e), creation_fee: e.creation_fee, archived_at: e.archived_at }
  }

  schemaStored(s: Schema): Record<string, any> {
    const { archived_at: _a, ...rest } = s
    return rest
  }

  // root_accreditation_ids follow the ac events (M5a1): the restart compare of M3a ignores them
  withoutRoots(s: Schema): Record<string, any> {
    const { root_accreditation_ids: _r, ...rest } = this.schemaStored(s)
    return rest
  }

  rateStored(r: Rate): Record<string, any> {
    const { marked: _m, created_at: _c, created_height: _h, ...rest } = r
    return rest
  }

  // Seeding from genesis (first segment) or comparing an exported genesis (later segments)

  private genesisItem(
    c: ChainR,
    entity_type: string,
    entity_key: string,
    changes: Record<string, any> | null,
    first: boolean,
    previous: Record<string, any> = {}
  ) {
    const modified = changes !== null && (entity_type === 'ECOSYSTEM' || entity_type === 'CREDENTIAL_SCHEMA')
    return this.push({
      height: c.initialHeight,
      origin: 'GENESIS',
      time: c.genesisTime,
      tx_hash: null,
      msg_index: null,
      proposal_id: null,
      msg: null,
      msg_type_url: null,
      msg_type: null,
      message: null,
      signer: null,
      corporation_id: null,
      event: null,
      attributes: {},
      entity_type,
      entity_key,
      changes: modified ? { ...changes, modified: c.genesisTime } : changes,
      previous,
      vs_ids: [],
      network: entity_type.startsWith('EXCHANGE_RATE'),
      restart: !first,
    })
  }

  private seed(c: ChainR, first: boolean): void {
    const g = c.appState
    const h = c.initialHeight
    // vs, co: owners, policies, identifier rows (first segment only: later ones continue)
    for (const corp of g.co?.corporations ?? []) this.policy.set(corp.policy_address, corp.id)
    if (first) {
      for (const v of g.vs?.verifiable_services ?? []) {
        this.owner.set(v.id, v.corporation_id)
        this.rows.push({
          vs_id: v.id,
          vid: v.vid,
          acquired_at: v.created,
          acquired_height: h,
          replaced_at: null,
          replaced_height: null,
          transition_until: null,
        })
      }
    }
    // ecosystems
    for (const e of g.ec?.ecosystems ?? []) {
      const known = this.ecoAt(e.id, h - 1)
      const stored: Eco = {
        id: e.id,
        vs_id: e.vs_id,
        created: e.created,
        archived: e.archived,
        language: e.language,
        active_version: e.active_version,
        acceptance_deadline: e.acceptance_deadline ?? null,
        creation_fee: known?.creation_fee ?? null,
        archived_at: null,
        history: [
          {
            ecosystem_id: e.id,
            vs_id: e.vs_id,
            from: e.created,
            from_height: String(h),
            until: null,
            until_height: null,
            transition_until: null,
          },
        ],
      }
      if (!known) {
        this.setEco(e.id, h, stored)
        this.genesisItem(c, 'ECOSYSTEM', e.id, this.ecoGenesis(stored), first)
        continue
      }
      // restart: equal gives no item
      const same = ['vs_id', 'created', 'archived', 'language'].every((k) => (known as any)[k] === (stored as any)[k])
      if (!same) {
        const next = clone(known)
        Object.assign(next, { vs_id: e.vs_id, created: e.created, archived: e.archived, language: e.language })
        if (next.history[next.history.length - 1].vs_id !== e.vs_id) {
          const open = next.history[next.history.length - 1]
          open.until = c.genesisTime
          open.until_height = String(h)
          next.history.push({
            ecosystem_id: e.id,
            vs_id: e.vs_id,
            from: c.genesisTime,
            from_height: String(h),
            until: null,
            until_height: null,
            transition_until: null,
          })
        }
        this.setEco(e.id, h, next)
        this.genesisItem(c, 'ECOSYSTEM', e.id, this.ecoGenesis(next), first)
      }
    }
    // gf rows of ecosystems (versions and documents with an ecosystem)
    if (first) {
      const versions = (g.gf?.versions ?? []).filter((v: any) => v.ecosystem_id !== '0')
      const verIds = new Set(versions.map((v: any) => v.id))
      for (const v of versions) this.genesisItem(c, 'GOVERNANCE_FRAMEWORK_VERSION', v.id, null, first)
      for (const d of g.gf?.documents ?? []) {
        if (verIds.has(d.gfv_id)) this.genesisItem(c, 'GOVERNANCE_FRAMEWORK_DOCUMENT', d.id, null, first)
      }
    }
    // credential schemas: the genesis string takes the $id of this indexer's vpr_id and is canonicalized (S10)
    for (const s of g.cs?.credential_schemas ?? []) {
      const known = this.schemaAt(s.id, h - 1)
      // a schema the index holds keeps its stored $id: a restart changes no $id (A1)
      const json = known ? keepId(s.json_schema, known.json_schema) : withId(s.json_schema, this.vpr, s.id)
      const stored = { ...this.schemaFrom(s, json, s.created, null), creation_fee: known?.creation_fee ?? null }
      if (!known) {
        this.setSchema(s.id, h, stored)
        this.genesisItem(c, 'CREDENTIAL_SCHEMA', s.id, this.schemaStored(stored), first)
      } else if (JSON.stringify(this.withoutRoots(known)) !== JSON.stringify(this.withoutRoots(stored))) {
        this.setSchema(s.id, h, stored)
        // the fee is not exported, so a restart item of a held schema has none (L5761)
        const { creation_fee: _f, ...exported } = this.schemaStored(stored)
        this.genesisItem(c, 'CREDENTIAL_SCHEMA', s.id, exported, first)
      }
    }
    // exchange rates and authorizations
    const gt = parseNs(c.genesisTimeRaw)
    for (const r of g.xr?.exchange_rates ?? []) {
      const known = this.rateAt(r.id, h - 1)
      const stored: Rate = {
        id: r.id,
        base_asset_type: r.base_asset_type,
        base_asset: r.base_asset,
        quote_asset_type: r.quote_asset_type,
        quote_asset: r.quote_asset,
        rate: r.rate,
        rate_scale: r.rate_scale,
        anchor_rate: r.anchor_rate,
        anchor_epoch: r.anchor_epoch,
        validity_duration: r.validity_duration,
        expires: wholeSeconds(r.expires),
        state: r.state,
        updated: wholeSeconds(r.updated),
        last_feeder: null,
        created_at: c.genesisTime,
        created_height: String(h),
        marked: parseNs(r.expires) <= gt ? wholeSeconds(r.expires) : null,
      }
      if (!known) {
        this.setRate(r.id, h, stored)
        this.genesisItem(c, 'EXCHANGE_RATE', r.id, this.rateStored(stored), first)
        continue
      }
      if (
        JSON.stringify(this.rateStored(known)) !==
        JSON.stringify(this.rateStored({ ...stored, last_feeder: known.last_feeder }))
      ) {
        const next = {
          ...stored,
          last_feeder: known.last_feeder,
          created_at: known.created_at,
          created_height: known.created_height,
        }
        this.setRate(r.id, h, next)
        this.genesisItem(c, 'EXCHANGE_RATE', r.id, this.rateStored(next), first)
      }
    }
    this.seedAuths(c, first)
  }

  private authFrom(a: any, c: ChainR): Auth {
    return {
      id: String(++this.authRowSeq),
      xr_id: a.xr_id,
      feeder: a.feeder,
      expiration: wholeSeconds(a.expiration),
      min_interval: a.min_interval ?? '0s',
      max_deviation_bps: a.max_deviation_bps ?? 0,
      granted_at: c.genesisTime,
      granted_height: String(c.initialHeight),
      last_update_at: null,
      last_update_height: null,
      deleted: false,
      deleted_at: null,
      deleted_height: null,
      swept_height: null,
      end_reason: null,
      deleted_tx_hash: null,
    }
  }

  private authFields(a: Auth): Record<string, any> {
    return {
      xr_id: a.xr_id,
      feeder: a.feeder,
      expiration: a.expiration,
      min_interval: a.min_interval,
      max_deviation_bps: a.max_deviation_bps,
    }
  }

  private liveRow(xrId: string, feeder: string): { row: Auth; versions: Ver<Auth>[] } | undefined {
    for (let i = this.auths.length - 1; i >= 0; i--) {
      const a = this.auths[i]
      if (a.row.xr_id === xrId && a.row.feeder === feeder) return a.row.deleted ? undefined : a
    }
    return undefined
  }

  private seedAuths(c: ChainR, first: boolean): void {
    const h = c.initialHeight
    const exported: any[] = c.appState.xr?.exchange_rate_authorizations ?? []
    for (const a of exported) {
      const live = this.liveRow(a.xr_id, a.feeder)
      const next = this.authFrom(a, c)
      if (!live) {
        const entry = { row: next, versions: [] as Ver<Auth>[] }
        this.auths.push(entry)
        this.setAuth(entry, h)
        this.genesisItem(c, 'EXCHANGE_RATE_AUTHORIZATION', `${a.xr_id}/${a.feeder}`, this.authFields(next), first)
        continue
      }
      const same = JSON.stringify(this.authFields(live.row)) === JSON.stringify(this.authFields(next))
      if (same) {
        this.authRowSeq--
        continue
      }
      // A24: the live row ends REPLACED, a new row starts with a GENESIS item
      live.row.deleted = true
      live.row.deleted_at = c.genesisTime
      live.row.deleted_height = String(h)
      live.row.end_reason = 'REPLACED'
      this.setAuth(live, h)
      const entry = { row: next, versions: [] as Ver<Auth>[] }
      this.auths.push(entry)
      this.setAuth(entry, h)
      this.genesisItem(c, 'EXCHANGE_RATE_AUTHORIZATION', `${a.xr_id}/${a.feeder}`, this.authFields(next), first)
    }
    // X23: a live row absent from the export ends GENESIS_REMOVED
    if (!first) {
      for (const a of this.auths) {
        if (a.row.deleted) continue
        if (!exported.some((x) => x.xr_id === a.row.xr_id && x.feeder === a.row.feeder)) {
          a.row.deleted = true
          a.row.deleted_at = c.genesisTime
          a.row.deleted_height = String(h)
          a.row.end_reason = 'GENESIS_REMOVED'
          this.setAuth(a, h)
          // an item with the markers the row got, `previous` the values before
          this.genesisItem(
            c,
            'EXCHANGE_RATE_AUTHORIZATION',
            `${a.row.xr_id}/${a.row.feeder}`,
            {
              deleted: true,
              deleted_at: c.genesisTime,
              deleted_height: String(h),
              end_reason: 'GENESIS_REMOVED',
              deleted_tx_hash: null,
            },
            first,
            { deleted: false, deleted_at: null, deleted_height: null, end_reason: null, deleted_tx_hash: null }
          )
        }
      }
    }
  }

  private schemaFrom(s: any, json: string, created: string, anchoringAttr: string | null): Schema {
    const doc = JSON.parse(json)
    const digest = digestSri(json)
    void anchoringAttr
    return {
      id: s.id,
      ecosystem_id: s.ecosystem_id,
      created,
      archived: s.archived ?? false,
      json_schema: json,
      issuer_grantor_accreditation_validity_period: s.issuer_grantor_accreditation_validity_period,
      verifier_grantor_accreditation_validity_period: s.verifier_grantor_accreditation_validity_period,
      issuer_accreditation_validity_period: s.issuer_accreditation_validity_period,
      verifier_accreditation_validity_period: s.verifier_accreditation_validity_period,
      holder_accreditation_validity_period: s.holder_accreditation_validity_period,
      issuer_onboarding_mode: s.issuer_onboarding_mode,
      verifier_onboarding_mode: s.verifier_onboarding_mode,
      verifier_credential_schema_ids: s.verifier_credential_schema_ids ?? [],
      holder_onboarding_mode: s.holder_onboarding_mode,
      subject_kind: s.subject_kind,
      presentation_mode: s.presentation_mode,
      credential_format: s.credential_format,
      credential_anchoring: s.credential_anchoring,
      presentation_validity_period: s.presentation_validity_period ?? '0s',
      pricing_asset_type: s.pricing_asset_type,
      pricing_asset: s.pricing_asset,
      digest_algorithm: s.digest_algorithm,
      root_accreditation_ids: s.root_accreditation_ids ?? [],
      json_schema_id: doc.$id,
      title: doc.title,
      description: doc.description,
      json_schema_digest_sri: digest,
      ecs_kind: ecsKindOf(digest),
      archived_at: null,
      creation_fee: null,
    }
  }

  // Block processing

  private block(_c: ChainR, b: BlockR): void {
    const h = b.height
    for (const l of located(b)) this.event(l, b)
    this.expire(b, h)
    void h
  }

  private proposalId(l: Located): string | null {
    const ex = (l.tx?.events ?? []).filter((e) => e.type === 'cosmos.group.v1.EventExec')
    if (ex.length === 0) return null
    const same = ex.find((e) => e.msgIndex === l.ev.msgIndex) ?? ex[0]
    return jattr(same, 'proposal_id') ?? null
  }

  // An item of an M3a event with the fields every such item carries
  private evItem(l: Located, b: BlockR, entity_type: string, entity_key: string, extra: Partial<Item>): Item {
    const m = messageOf(l)
    const proposal = m.proposal
    const body = m.body
    const corpAddr: string | undefined = body.corporation || body.signer
    const attrs: Record<string, string> = {}
    for (const [k, v] of Object.entries(l.ev.attrs)) {
      if (k === 'module' || k === 'msg' || k === 'msg_index' || k === 'mode') continue
      attrs[k] = v
    }
    return this.push({
      height: b.height,
      origin: proposal ? 'PROPOSAL' : 'TX',
      time: b.time,
      tx_hash: l.tx?.hash ?? null,
      msg_index: l.ev.msgIndex,
      proposal_id: proposal ? this.proposalId(l) : null,
      msg: msgName(m.url),
      msg_type_url: m.url,
      msg_type: MSG_TYPE[m.url] ?? null,
      message: body,
      signer: body.signer ?? null,
      corporation_id: (corpAddr && this.policy.get(corpAddr)) || null,
      event: { module: l.ev.module as string, type: l.ev.type },
      attributes: attrs,
      entity_type,
      entity_key,
      changes: {},
      previous: {},
      vs_ids: [],
      network: false,
      ...extra,
    })
  }

  private event(l: Located, b: BlockR): void {
    const a = l.ev.attrs
    const key = `${l.ev.module}/${l.ev.type}`
    const h = b.height
    switch (key) {
      case 'co/create_corporation':
        this.owner.set(a.vs_id, a.corporation_id)
        this.policy.set(a.policy_address, a.corporation_id)
        this.rows.push({
          vs_id: a.vs_id,
          vid: a.vid,
          acquired_at: a.now,
          acquired_height: h,
          replaced_at: null,
          replaced_height: null,
          transition_until: null,
        })
        return
      case 'vs/register_verifiable_service':
        this.owner.set(a.vs_id, a.corporation_id)
        this.rows.push({
          vs_id: a.vs_id,
          vid: a.vid,
          acquired_at: a.now,
          acquired_height: h,
          replaced_at: null,
          replaced_height: null,
          transition_until: null,
        })
        return
      case 'vs/rotate_verifiable_identifier': {
        const open = this.rows.find((r) => r.vs_id === a.vs_id && r.replaced_at === null && r.vid === a.former)
        if (open) {
          open.replaced_at = a.now
          open.replaced_height = h
          open.transition_until = a.transition_until
        }
        this.rows.push({
          vs_id: a.vs_id,
          vid: a.vid,
          acquired_at: a.now,
          acquired_height: h,
          replaced_at: null,
          replaced_height: null,
          transition_until: null,
        })
        return
      }
      case 'gf/increase_active_governance_framework_version':
        if (a.ecosystem_id !== undefined) {
          const list = this.increases.get(a.ecosystem_id) ?? []
          list.push({ height: h, version: Number(a.version), acceptance_deadline: a.acceptance_deadline })
          this.increases.set(a.ecosystem_id, list)
          const next = clone(this.ecoAt(a.ecosystem_id, h) as Eco)
          next.active_version = Number(a.version)
          next.acceptance_deadline = a.acceptance_deadline ?? null
          this.setEco(a.ecosystem_id, h, next)
          const touched = this.modifiedAt.get(`ECOSYSTEM/${a.ecosystem_id}`) ?? []
          touched.push({ h, time: b.time })
          this.modifiedAt.set(`ECOSYSTEM/${a.ecosystem_id}`, touched)
        }
        return
      case 'ec/create_ecosystem':
        this.ecCreate(l, b)
        return
      case 'ec/update_ecosystem':
        this.ecUpdate(l, b)
        return
      case 'ec/archive_ecosystem':
        this.ecArchive(l, b)
        return
      case 'cs/create_credential_schema':
        this.csCreate(l, b)
        return
      case 'cs/update_credential_schema':
        this.csUpdate(l, b)
        return
      case 'cs/archive_credential_schema':
        this.csArchive(l, b)
        return
      case 'xr/create_exchange_rate':
        this.xrCreate(l, b)
        return
      case 'xr/update_exchange_rate':
        this.xrUpdate(l, b)
        return
      case 'xr/set_exchange_rate_state':
        this.xrState(l, b)
        return
      case 'xr/grant_exchange_rate_authorization':
        this.xrGrant(l, b)
        return
      case 'xr/revoke_exchange_rate_authorization':
        this.xrRevoke(l, b)
        return
    }
  }

  // ec

  private ecCreate(l: Located, b: BlockR): void {
    const a = l.ev.attrs
    const body = messageOf(l).body
    const eco: Eco = {
      id: a.ecosystem_id,
      vs_id: String(body.vs_id),
      created: a.now,
      archived: false,
      language: body.language,
      active_version: 1,
      acceptance_deadline: null,
      creation_fee: { denom: UVNA, amount: a.creation_fee },
      archived_at: null,
      history: [
        {
          ecosystem_id: a.ecosystem_id,
          vs_id: String(body.vs_id),
          from: a.now,
          from_height: String(b.height),
          until: null,
          until_height: null,
          transition_until: null,
        },
      ],
    }
    this.setEco(eco.id, b.height, eco)
    const extra = { vs_ids: [eco.vs_id] }
    this.evItem(l, b, 'ECOSYSTEM', eco.id, {
      ...extra,
      changes: { ...this.ecoStored(eco), creation_fee: eco.creation_fee, archived_at: null, modified: b.time },
    })
    this.evItem(l, b, 'GOVERNANCE_FRAMEWORK_VERSION', a.gfv_id, { ...extra, changes: null })
    this.evItem(l, b, 'GOVERNANCE_FRAMEWORK_DOCUMENT', a.gfd_id, { ...extra, changes: null })
  }

  private ecUpdate(l: Located, b: BlockR): void {
    const a = l.ev.attrs
    const old = clone(this.ecoAt(a.ecosystem_id, b.height) as Eco)
    const next = clone(old)
    next.vs_id = a.vs_id
    const open = next.history[next.history.length - 1]
    open.until = a.now
    open.until_height = String(b.height)
    open.transition_until = a.transition_until
    next.history.push({
      ecosystem_id: next.id,
      vs_id: a.vs_id,
      from: a.now,
      from_height: String(b.height),
      until: null,
      until_height: null,
      transition_until: null,
    })
    const prevModified = this.modifiedOf('ECOSYSTEM', next.id, b.height) ?? old.created
    this.setEco(next.id, b.height, next)
    this.evItem(l, b, 'ECOSYSTEM', next.id, {
      vs_ids: [a.vs_id, a.former_vs_id],
      changes: { vs_id: a.vs_id, ecosystem_vs_history: next.history, modified: b.time },
      previous: { vs_id: a.former_vs_id, ecosystem_vs_history: old.history, modified: prevModified },
    })
  }

  private ecArchive(l: Located, b: BlockR): void {
    const a = l.ev.attrs
    const body = messageOf(l).body
    const old = this.ecoAt(a.ecosystem_id, b.height) as Eco
    const next = clone(old)
    next.archived = body.archive === true
    next.archived_at = next.archived ? b.time : null
    const prevModified = this.modifiedOf('ECOSYSTEM', next.id, b.height) ?? old.created
    this.setEco(next.id, b.height, next)
    this.evItem(l, b, 'ECOSYSTEM', next.id, {
      vs_ids: [next.vs_id],
      changes: { archived: next.archived, archived_at: next.archived_at, modified: b.time },
      previous: { archived: old.archived, archived_at: old.archived_at, modified: prevModified },
    })
  }

  // cs

  private csCreate(l: Located, b: BlockR): void {
    const a = l.ev.attrs
    const body = messageOf(l).body
    const opt = (v: any): number => (v && typeof v === 'object' ? Number(v.value ?? 0) : 0)
    const pricing =
      typeof body.pricing_asset_type === 'number'
        ? PRICING_ASSET_TYPE[body.pricing_asset_type]
        : body.pricing_asset_type
    const anchoring = a.credential_anchoring ?? CREDENTIAL_ANCHORING[body.credential_anchoring]
    const raw = {
      id: a.schema_id,
      ecosystem_id: String(body.ecosystem_id),
      archived: false,
      issuer_grantor_accreditation_validity_period: opt(body.issuer_grantor_accreditation_validity_period),
      verifier_grantor_accreditation_validity_period: opt(body.verifier_grantor_accreditation_validity_period),
      issuer_accreditation_validity_period: opt(body.issuer_accreditation_validity_period),
      verifier_accreditation_validity_period: opt(body.verifier_accreditation_validity_period),
      holder_accreditation_validity_period: opt(body.holder_accreditation_validity_period),
      issuer_onboarding_mode: ISSUER_MODE[body.issuer_onboarding_mode],
      verifier_onboarding_mode: VERIFIER_MODE[body.verifier_onboarding_mode],
      verifier_credential_schema_ids: (body.verifier_credential_schema_ids ?? []).map(String),
      holder_onboarding_mode: HOLDER_MODE[body.holder_onboarding_mode],
      subject_kind: SUBJECT_KIND[body.subject_kind],
      presentation_mode: PRESENTATION_MODE[body.presentation_mode],
      credential_format: CREDENTIAL_FORMAT[body.credential_format],
      credential_anchoring: anchoring,
      presentation_validity_period: body.presentation_validity_period ?? '0s',
      pricing_asset_type: pricing,
      pricing_asset: body.pricing_asset,
      digest_algorithm: body.digest_algorithm,
      root_accreditation_ids: [],
    }
    // the event's json_schema is the stored string, as emitted
    const s = {
      ...this.schemaFrom(raw, a.json_schema, a.now, anchoring),
      creation_fee: { denom: UVNA, amount: a.creation_fee },
    }
    this.setSchema(s.id, b.height, s)
    const eco = this.ecoAt(s.ecosystem_id, b.height)
    this.evItem(l, b, 'CREDENTIAL_SCHEMA', s.id, {
      vs_ids: eco ? [eco.vs_id] : [],
      changes: { ...this.schemaStored(s), modified: b.time },
    })
  }

  private csUpdate(l: Located, b: BlockR): void {
    const a = l.ev.attrs
    const old = this.schemaAt(a.schema_id, b.height) as Schema
    const next = clone(old)
    const fields = [
      'issuer_grantor_accreditation_validity_period',
      'verifier_grantor_accreditation_validity_period',
      'issuer_accreditation_validity_period',
      'verifier_accreditation_validity_period',
      'holder_accreditation_validity_period',
    ] as const
    for (const f of fields) (next as any)[f] = Number(a[f])
    next.presentation_validity_period = `${a.presentation_validity_period}s`
    next.verifier_credential_schema_ids = a.verifier_credential_schema_ids
      ? a.verifier_credential_schema_ids.split(',')
      : []
    const changes: Record<string, any> = {}
    const previous: Record<string, any> = {}
    for (const f of [...fields, 'presentation_validity_period', 'verifier_credential_schema_ids'] as const) {
      if (JSON.stringify((old as any)[f]) !== JSON.stringify((next as any)[f])) {
        changes[f] = (next as any)[f]
        previous[f] = (old as any)[f]
      }
    }
    previous.modified = this.modifiedOf('CREDENTIAL_SCHEMA', next.id, b.height) ?? old.created
    changes.modified = b.time
    this.setSchema(next.id, b.height, next)
    const eco = this.ecoAt(next.ecosystem_id, b.height)
    this.evItem(l, b, 'CREDENTIAL_SCHEMA', next.id, { vs_ids: eco ? [eco.vs_id] : [], changes, previous })
  }

  private csArchive(l: Located, b: BlockR): void {
    const a = l.ev.attrs
    const body = messageOf(l).body
    const old = this.schemaAt(a.schema_id, b.height) as Schema
    const next = clone(old)
    next.archived = body.archive === true
    next.archived_at = next.archived ? b.time : null
    const prevModified = this.modifiedOf('CREDENTIAL_SCHEMA', next.id, b.height) ?? old.created
    this.setSchema(next.id, b.height, next)
    const eco = this.ecoAt(next.ecosystem_id, b.height)
    this.evItem(l, b, 'CREDENTIAL_SCHEMA', next.id, {
      vs_ids: eco ? [eco.vs_id] : [],
      changes: { archived: next.archived, archived_at: next.archived_at, modified: b.time },
      previous: { archived: old.archived, archived_at: old.archived_at, modified: prevModified },
    })
  }

  // xr

  expiredAt(r: Rate, t: bigint): boolean {
    return parseNs(r.expires) <= t
  }

  private xrCreate(l: Located, b: BlockR): void {
    const a = l.ev.attrs
    const body = messageOf(l).body
    const r: Rate = {
      id: a.xr_id,
      base_asset_type: assetType(body.base_asset_type),
      base_asset: body.base_asset,
      quote_asset_type: assetType(body.quote_asset_type),
      quote_asset: body.quote_asset,
      rate: String(body.rate),
      rate_scale: Number(body.rate_scale),
      // the anchor of a new rate is the msg rate, its epoch the event's (L4776-L4787)
      anchor_rate: String(body.rate),
      anchor_epoch: a.anchor_epoch,
      validity_duration: body.validity_duration,
      expires: a.expires,
      state: false,
      updated: a.updated,
      last_feeder: null,
      created_at: b.time,
      created_height: String(b.height),
      marked: null,
    }
    this.setRate(r.id, b.height, r)
    this.evItem(l, b, 'EXCHANGE_RATE', r.id, {
      network: true,
      changes: this.rateStored(r),
    })
  }

  // X16: expired and usable before and after the item, both at the block time of the item's block
  private flags(before: Rate, after: Rate, t: bigint) {
    const eb = this.expiredAt(before, t)
    const ea = this.expiredAt(after, t)
    const ub = before.state && !eb
    const ua = after.state && !ea
    const changes: Record<string, any> = {}
    const previous: Record<string, any> = {}
    if (eb !== ea) {
      changes.expired = ea
      previous.expired = eb
    }
    if (ub !== ua) {
      changes.usable = ua
      previous.usable = ub
    }
    return { changes, previous }
  }

  private xrUpdate(l: Located, b: BlockR): void {
    const a = l.ev.attrs
    const m = messageOf(l)
    const old = this.rateAt(a.xr_id, b.height) as Rate
    const next = clone(old)
    next.rate = String(m.body.rate)
    next.updated = a.updated
    next.expires = a.expires
    next.last_feeder = m.body.signer
    next.anchor_rate = a.anchor_rate
    next.anchor_epoch = a.anchor_epoch
    const anchor = (['anchor_rate', 'anchor_epoch'] as const).filter((k) => next[k] !== old[k])
    const anchorOf = (r: Rate) => Object.fromEntries(anchor.map((k) => [k, r[k]]))
    const f = this.flags(old, next, b.ns)
    this.setRate(next.id, b.height, next)
    const row = this.liveRow(next.id, m.body.signer)
    if (row) {
      row.row.last_update_at = b.time
      row.row.last_update_height = String(b.height)
      this.setAuth(row, b.height)
    }
    this.evItem(l, b, 'EXCHANGE_RATE', next.id, {
      network: true,
      changes: {
        rate: next.rate,
        updated: next.updated,
        expires: next.expires,
        last_feeder: next.last_feeder,
        ...anchorOf(next),
        ...f.changes,
      },
      previous: {
        rate: old.rate,
        updated: old.updated,
        expires: old.expires,
        last_feeder: old.last_feeder,
        ...anchorOf(old),
        ...f.previous,
      },
    })
  }

  private xrState(l: Located, b: BlockR): void {
    const a = l.ev.attrs
    const m = messageOf(l)
    const old = this.rateAt(a.xr_id, b.height) as Rate
    const next = clone(old)
    next.state = m.body.state === true
    const f = this.flags(old, next, b.ns)
    this.setRate(next.id, b.height, next)
    this.evItem(l, b, 'EXCHANGE_RATE', next.id, {
      network: true,
      changes: { state: next.state, ...(f.changes.usable !== undefined ? { usable: f.changes.usable } : {}) },
      previous: { state: old.state, ...(f.previous.usable !== undefined ? { usable: f.previous.usable } : {}) },
    })
  }

  private xrGrant(l: Located, b: BlockR): void {
    const a = l.ev.attrs
    const m = messageOf(l)
    const live = this.liveRow(a.xr_id, a.feeder)
    if (live) {
      live.row.deleted = true
      live.row.deleted_at = b.time
      live.row.deleted_height = String(b.height)
      live.row.end_reason = 'REPLACED'
      live.row.deleted_tx_hash = l.tx?.hash ?? null
      this.setAuth(live, b.height)
    }
    const row: Auth = {
      id: String(++this.authRowSeq),
      xr_id: a.xr_id,
      feeder: a.feeder,
      expiration: wholeSeconds(m.body.expiration),
      min_interval: m.body.min_interval ?? '0s',
      max_deviation_bps: m.body.max_deviation_bps ?? 0,
      granted_at: b.time,
      granted_height: String(b.height),
      last_update_at: null,
      last_update_height: null,
      deleted: false,
      deleted_at: null,
      deleted_height: null,
      swept_height: null,
      end_reason: null,
      deleted_tx_hash: null,
    }
    const entry = { row, versions: [] as Ver<Auth>[] }
    this.auths.push(entry)
    this.setAuth(entry, b.height)
    this.evItem(l, b, 'EXCHANGE_RATE_AUTHORIZATION', `${a.xr_id}/${a.feeder}`, {
      network: true,
      changes: this.authFields(row),
    })
  }

  private xrRevoke(l: Located, b: BlockR): void {
    const a = l.ev.attrs
    const live = this.liveRow(a.xr_id, a.feeder)
    if (live) {
      live.row.deleted = true
      live.row.deleted_at = b.time
      live.row.deleted_height = String(b.height)
      live.row.end_reason = 'REVOKED'
      live.row.deleted_tx_hash = l.tx?.hash ?? null
      this.setAuth(live, b.height)
    }
    this.evItem(l, b, 'EXCHANGE_RATE_AUTHORIZATION', `${a.xr_id}/${a.feeder}`, {
      network: true,
      changes: {
        deleted: true,
        deleted_at: b.time,
        deleted_height: String(b.height),
        end_reason: 'REVOKED',
        deleted_tx_hash: l.tx?.hash ?? null,
      },
      previous: { deleted: false, deleted_at: null, deleted_height: null, end_reason: null, deleted_tx_hash: null },
    })
  }

  // X17: expiry items at the end of the block, one per rate in id order
  private expire(b: BlockR, h: number): void {
    for (const id of this.rateIds()) {
      const r = this.rateAt(id, h)
      if (!r) continue
      if (parseNs(r.expires) <= b.ns && r.marked !== r.expires) {
        const next = clone(r)
        next.marked = r.expires
        this.setRate(id, h, next)
        this.push({
          height: h,
          origin: 'END_BLOCK',
          time: b.time,
          tx_hash: null,
          msg_index: null,
          proposal_id: null,
          msg: null,
          msg_type_url: null,
          msg_type: null,
          message: null,
          signer: null,
          corporation_id: null,
          event: null,
          attributes: {},
          entity_type: 'EXCHANGE_RATE',
          entity_key: id,
          changes: r.state ? { expired: true, usable: false } : { expired: true },
          previous: r.state ? { expired: false, usable: true } : { expired: false },
          vs_ids: [],
          network: true,
        })
      }
    }
  }
}

// Response objects ------------------------------------------------------------------------------------------

const asNum = (s: string): number => Number(s)

export function ecosystemJson(w: World, id: string, h: number): any {
  const e = w.ecoAt(id, h)
  if (!e) throw new Error(`no ecosystem ${id} at ${h}`)
  const schemas = w
    .schemaIds()
    .map((sid) => w.schemaAt(sid, h) as Schema)
    .filter((s) => s && s.ecosystem_id === id)
  return {
    id: e.id,
    vs_id: e.vs_id,
    created: e.created,
    archived: e.archived,
    language: e.language,
    active_version: e.active_version,
    acceptance_deadline: e.acceptance_deadline,
    vid: w.vidAt(e.vs_id, h),
    corporation_id: w.ownerOf(e.vs_id),
    modified: w.modifiedOf('ECOSYSTEM', id, h) ?? e.created,
    archived_at: e.archived_at,
    creation_fee: e.creation_fee,
    ecosystem_vs_history: e.history
      .filter((r) => asNum(r.from_height) <= h)
      .map((r) =>
        r.until_height !== null && asNum(r.until_height) > h
          ? { ...r, until: null, until_height: null, transition_until: null }
          : r
      ),
    archived_schemas: schemas.filter((s) => s.archived).length,
    active_schemas: schemas.filter((s) => !s.archived).length,
  }
}

export function schemaJson(w: World, id: string, h: number): any {
  const s = w.schemaAt(id, h)
  if (!s) throw new Error(`no schema ${id} at ${h}`)
  const { root_accreditation_ids: _r, ...rest } = s
  return { ...rest, modified: w.modifiedOf('CREDENTIAL_SCHEMA', id, h) ?? s.created }
}

export function rateJson(w: World, id: string, h: number): any {
  const r = w.rateAt(id, h)
  if (!r) throw new Error(`no rate ${id} at ${h}`)
  const t = w.ns(h)
  const expired = parseNs(r.expires) <= t
  const { marked: _m, ...rest } = r
  return { ...rest, expired, usable: r.state && !expired }
}

export function authJson(w: World, a: Auth, h: number): any {
  const t = w.ns(h)
  return { ...a, expired: parseNs(a.expiration) <= t }
}

// Price per XR-QRY-3 step 3, in integer arithmetic
export function priceOf(amount: bigint, rate: string, scale: number): bigint {
  return (amount * BigInt(rate)) / 10n ** BigInt(scale)
}

export const addDays = (raw: string, days: number): string => addSeconds(raw, days * 86400)
export { durationSeconds, renderNs }
export const jsId = jsonSchemaId
