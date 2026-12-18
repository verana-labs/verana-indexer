// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The brute-force reference of the statistics: it replays the events and the genesis states of the recordings into
// plain maps, recomputes every metric of every entity after every block from those maps by the rules of the spec,
// and derives every bucket from the changes. It shares nothing with src/.
import {
  type BlockR,
  bucketStart,
  type ChainR,
  decodeMsg,
  type Ev,
  GRANULARITIES,
  type Granularity,
  loadChain,
  nextBucket,
  parseNs,
  renderNs,
  type Tile,
  type TxR,
  tiling,
} from './_chain'

export * from './_chain'

export type Kind = 'GLOBAL' | 'ECOSYSTEM' | 'CREDENTIAL_SCHEMA' | 'ACCREDITATION' | 'CORPORATION' | 'VERIFIABLE_SERVICE'
// the enum order of the statistics scope (L4815)
export const KINDS: Kind[] = [
  'GLOBAL',
  'ECOSYSTEM',
  'CREDENTIAL_SCHEMA',
  'ACCREDITATION',
  'CORPORATION',
  'VERIFIABLE_SERVICE',
]

export const METRICS = [
  'accreditations',
  'participations',
  'tu',
  'fiat_value',
  'corporations',
  'verifiable_services',
  'active_ecosystems',
  'archived_ecosystems',
  'active_schemas',
  'archived_schemas',
  'issued',
  'verified',
  'ecosystem_slash_events',
  'ecosystem_slashed_tu',
  'ecosystem_repaid_tu',
  'network_slash_events',
  'network_slashed_tu',
  'network_repaid_tu',
] as const
export type Metric = (typeof METRICS)[number]

export const DECIMAL_METRICS: ReadonlySet<string> = new Set([
  'tu',
  'fiat_value',
  'ecosystem_slashed_tu',
  'ecosystem_repaid_tu',
  'network_slashed_tu',
  'network_repaid_tu',
])

export const ROLE_NAMES = ['ECOSYSTEM', 'ISSUER_GRANTOR', 'ISSUER', 'VERIFIER_GRANTOR', 'VERIFIER', 'HOLDER'] as const

// Value vector: the 18 metrics, then the accreditations per role, then the participations per role
export type Vec = bigint[]
export const NV = METRICS.length + 12
const M: Record<string, number> = Object.fromEntries(METRICS.map((m, i) => [m, i]))
export const IDX = M
const ACC_ROLE = METRICS.length
const PART_ROLE = METRICS.length + 6
export const zero = (): Vec => new Array<bigint>(NV).fill(0n)

export const D18 = 10n ** 18n

export function dec(text: string | undefined | null): bigint {
  if (text === undefined || text === null || text === '') return 0n
  const neg = text.startsWith('-')
  const [i, f = ''] = text.replace('-', '').split('.')
  const v = BigInt(i || '0') * D18 + BigInt(f.padEnd(18, '0').slice(0, 18))
  return neg ? -v : v
}

export function decOut(v: bigint): string {
  const neg = v < 0n
  const a = neg ? -v : v
  return `${neg ? '-' : ''}${a / D18}.${(a % D18).toString().padStart(18, '0')}`
}

export const ekey = (kind: Kind, id: number | string): string => (kind === 'GLOBAL' ? 'GLOBAL' : `${kind}:${id}`)
export const kindOf = (ek: string): Kind => ek.split(':')[0] as Kind
export const idOf = (ek: string): string | null => (ek === 'GLOBAL' ? null : ek.split(':')[1])

// State rebuilt from events and genesis

interface Entry {
  id: number
  schema: number
  role: string
  vs: number
  validator: number | null
  from: bigint | null
  until: bigint | null
  deleted: number | null
}

interface Part {
  vs: number
  schema: number
  role: string
  tu: bigint
  fiat: bigint
  unrepaid: bigint
  slashCount: number
  excluded: boolean
  entries: Set<number>
}

interface Td {
  unrepaid: bigint
  excluded: boolean
}

interface Cum {
  events: bigint
  slashed: bigint
  repaid: bigint
}

class State {
  corps = new Map<number, number>()
  vss = new Map<number, number>()
  ecos = new Map<number, boolean>()
  schemas = new Map<number, { eco: number; archived: boolean }>()
  entries = new Map<number, Entry>()
  parts = new Map<string, Part>()
  tds = new Map<number, Td>()
  keyCum = new Map<string, Cum>()
  net = new Map<number, Cum>()
  run = new Map<string, { issued: bigint; verified: bigint }>()
  peg = 0n

  corpOf(vs: number): number | undefined {
    return this.vss.get(vs)
  }
  ecoOf(schema: number): number | undefined {
    return this.schemas.get(schema)?.eco
  }
}

const pkey = (vs: number | string, schema: number | string, role: string): string => `${vs}/${schema}/${role}`
const n = (v: string | undefined): number => Number(v ?? '0')
const bool = (v: string | undefined): boolean => v === 'true'
const emptyCum = (): Cum => ({ events: 0n, slashed: 0n, repaid: 0n })

const timeOrNull = (v: any): bigint | null => {
  if (v === null || v === undefined || v === '' || v === '0' || v === 0) return null
  if (/^\d+$/.test(String(v))) return BigInt(String(v)) * 1_000_000_000n
  return parseNs(String(v))
}

export interface Point {
  h: number
  v: Vec
}

export interface BucketRow {
  start: bigint
  firstHeight: number
  lastHeight: number
  cumulative: Vec
  delta: Vec
}

export interface EntryLife {
  id: number
  vs: number
  validator: number | null
  schema: number
  created: number
  deleted: number | null
}

export interface PartLife {
  key: string
  vs: number
  schema: number
  role: string
  created: number
  deleted: number | null
}

export interface Restart {
  height: number
  // differences between the state the events lead to and the exported genesis; empty for a faithful export
  mismatches: string[]
}

const ANC_LIMIT = 10_000

// The event types that move a statistic; the others (renewals, skipped sweeps) change no input of any metric
const HANDLED: ReadonlySet<string> = new Set([
  'create_corporation',
  'register_verifiable_service',
  'create_ecosystem',
  'archive_ecosystem',
  'create_credential_schema',
  'archive_credential_schema',
  'start_onboarding',
  'validate_onboarding',
  'withdraw_onboarding_request',
  'create_root_accreditation',
  'self_create_accreditation',
  'set_accreditation_effective_until',
  'revoke_accreditation',
  'expire_accreditation',
  'slash_participation_trust_deposit',
  'set_participation_exclusion',
  'credential_issuance',
  'credential_presentation',
  'mint_trust_units',
  'slash_trust_deposit',
  'repay_slash',
  'set_corporation_exclusion',
  'close_epoch',
])

export class StatsOracle {
  readonly times = new Map<number, bigint>()
  readonly series = new Map<string, Point[]>()
  readonly created = new Map<string, number>()
  readonly restarts: Restart[] = []
  readonly segStarts: number[] = []
  initialHeight = 0
  lastHeight = 0
  private cached = new Map<string, { start: bigint; pts: Point[] }[]>()
  // lifetimes of the objects the indexer snapshot links, by block
  readonly entryLife = new Map<number, EntryLife>()
  readonly partLives: PartLife[] = []
  readonly ecoVs = new Map<number, { h: number; vs: number }[]>()
  private openParts = new Map<string, PartLife>()
  private h = 0
  // peg in force after each block, for the checks of fiat_value
  readonly pegAt = new Map<number, bigint>()

  constructor(readonly chains: ChainR[]) {
    this.run()
  }

  private st = new State()
  private touched = new Set<string>()
  private dirty = true
  private prev = new Map<string, Vec>()
  private prevActive = new Map<number, boolean>()

  private run(): void {
    this.initialHeight = this.chains[0].initialHeight
    for (const chain of this.chains) {
      this.segStarts.push(chain.initialHeight)
      chain.blocks.forEach((block, i) => {
        this.h = block.height
        if (i === 0 && !chain.continuation) this.seed(chain, block.height)
        this.times.set(block.height, block.ns)
        this.applyBlock(block)
        this.finish(block)
        this.lastHeight = block.height
      })
    }
  }

  // Genesis and restarts

  private seed(chain: ChainR, height: number): void {
    const app = chain.appState
    const st = this.st
    const first = this.restarts.length === 0 && st.corps.size === 0 && st.entries.size === 0 && st.parts.size === 0
    if (!first) this.restarts.push({ height, mismatches: this.compareGenesis(app) })
    else this.restarts.push({ height, mismatches: [] })
    for (const c of app.co?.corporations ?? []) st.corps.set(n(c.id), n(c.vs_id))
    for (const v of app.vs?.verifiable_services ?? []) st.vss.set(n(v.id), n(v.corporation_id))
    for (const e of app.ec?.ecosystems ?? []) {
      st.ecos.set(n(e.id), e.archived === true)
      const line = this.ecoVs.get(n(e.id)) ?? []
      if (line.length === 0 || line[line.length - 1].vs !== n(e.vs_id)) line.push({ h: height, vs: n(e.vs_id) })
      this.ecoVs.set(n(e.id), line)
    }
    for (const s of app.cs?.credential_schemas ?? [])
      st.schemas.set(n(s.id), { eco: n(s.ecosystem_id), archived: s.archived === true })
    const ids = new Set<number>((app.ac?.accreditations ?? []).map((a: any) => n(a.id)))
    for (const e of st.entries.values()) {
      if (e.deleted === null && !ids.has(e.id)) {
        e.deleted = height
        const life = this.entryLife.get(e.id)
        if (life) life.deleted = height
      }
    }
    for (const a of app.ac?.accreditations ?? []) {
      const prev = st.entries.get(n(a.id))
      if (!this.entryLife.has(n(a.id))) {
        this.entryLife.set(n(a.id), {
          id: n(a.id),
          vs: n(a.vs_id),
          validator: n(a.validator_accreditation_id) === 0 ? null : n(a.validator_accreditation_id),
          schema: n(a.schema_id),
          created: height,
          deleted: null,
        })
      }
      st.entries.set(n(a.id), {
        id: n(a.id),
        schema: n(a.schema_id),
        role: a.role,
        vs: n(a.vs_id),
        validator: n(a.validator_accreditation_id) === 0 ? null : n(a.validator_accreditation_id),
        from: timeOrNull(a.effective_from),
        until: timeOrNull(a.effective_until),
        deleted: prev?.deleted ?? null,
      })
    }
    st.parts = new Map()
    for (const p of app.td?.participation_trust_deposits ?? []) {
      st.parts.set(pkey(p.vs_id, p.schema_id, p.role), {
        vs: n(p.vs_id),
        schema: n(p.schema_id),
        role: p.role,
        tu: dec(p.tu),
        fiat: dec(p.fiat_cost),
        unrepaid: dec(p.unrepaid_slash),
        slashCount: Number(p.slash_count ?? 0),
        excluded: p.excluded === true,
        entries: new Set<number>((p.accreditation_ids ?? []).map((x: string) => n(x))),
      })
    }
    for (const [k, life] of this.openParts) {
      if (!st.parts.has(k)) {
        life.deleted = height
        this.openParts.delete(k)
      }
    }
    for (const [k, p] of st.parts) {
      if (this.openParts.has(k)) continue
      const life: PartLife = { key: k, vs: p.vs, schema: p.schema, role: p.role, created: height, deleted: null }
      this.partLives.push(life)
      this.openParts.set(k, life)
    }
    st.tds = new Map()
    for (const t of app.td?.trust_deposits ?? [])
      st.tds.set(n(t.corporation_id), { unrepaid: dec(t.unrepaid_slash), excluded: t.excluded === true })
    st.peg = dec(app.td?.tu_peg_value ?? app.td?.params?.tu_peg_value_genesis)
    this.dirty = true
  }

  private compareGenesis(app: any): string[] {
    const st = this.st
    const out: string[] = []
    const same = (what: string, a: unknown, b: unknown): void => {
      if (String(a) !== String(b)) out.push(`${what}: events ${a}, genesis ${b}`)
    }
    const setDiff = (what: string, mine: Iterable<string>, theirs: Iterable<string>): void => {
      const a = new Set(mine)
      const b = new Set(theirs)
      for (const x of a) if (!b.has(x)) out.push(`${what} ${x}: only in the events`)
      for (const x of b) if (!a.has(x)) out.push(`${what} ${x}: only in the genesis`)
    }
    setDiff(
      'corporation',
      [...st.corps.keys()].map(String),
      (app.co?.corporations ?? []).map((c: any) => String(c.id))
    )
    setDiff(
      'service entry',
      [...st.vss.keys()].map(String),
      (app.vs?.verifiable_services ?? []).map((c: any) => String(c.id))
    )
    setDiff(
      'ecosystem',
      [...st.ecos.keys()].map(String),
      (app.ec?.ecosystems ?? []).map((c: any) => String(c.id))
    )
    for (const e of app.ec?.ecosystems ?? [])
      if (st.ecos.has(n(e.id))) same(`ecosystem ${e.id} archived`, st.ecos.get(n(e.id)), e.archived === true)
    setDiff(
      'schema',
      [...st.schemas.keys()].map(String),
      (app.cs?.credential_schemas ?? []).map((c: any) => String(c.id))
    )
    for (const s of app.cs?.credential_schemas ?? []) {
      const mine = st.schemas.get(n(s.id))
      if (!mine) continue
      same(`schema ${s.id} archived`, mine.archived, s.archived === true)
      same(`schema ${s.id} ecosystem`, mine.eco, s.ecosystem_id)
    }
    const live = [...st.entries.values()].filter((e) => e.deleted === null)
    setDiff(
      'accreditation',
      live.map((e) => String(e.id)),
      (app.ac?.accreditations ?? []).map((a: any) => String(a.id))
    )
    for (const a of app.ac?.accreditations ?? []) {
      const e = st.entries.get(n(a.id))
      if (!e || e.deleted !== null) continue
      same(`accreditation ${a.id} from`, e.from, timeOrNull(a.effective_from))
      same(`accreditation ${a.id} until`, e.until, timeOrNull(a.effective_until))
      same(`accreditation ${a.id} validator`, e.validator ?? 0, a.validator_accreditation_id)
      same(`accreditation ${a.id} role`, e.role, a.role)
    }
    const gparts = new Map<string, any>(
      (app.td?.participation_trust_deposits ?? []).map((p: any) => [pkey(p.vs_id, p.schema_id, p.role), p])
    )
    setDiff('participation', st.parts.keys(), gparts.keys())
    for (const [k, p] of gparts) {
      const mine = st.parts.get(k)
      if (!mine) continue
      same(`participation ${k} tu`, mine.tu, dec(p.tu))
      same(`participation ${k} unrepaid`, mine.unrepaid, dec(p.unrepaid_slash))
      same(`participation ${k} slash_count`, mine.slashCount, p.slash_count ?? 0)
      same(`participation ${k} excluded`, mine.excluded, p.excluded === true)
      same(
        `participation ${k} entries`,
        [...mine.entries].sort((a, b) => a - b).join(','),
        [...(p.accreditation_ids ?? [])]
          .map(Number)
          .sort((a: number, b: number) => a - b)
          .join(',')
      )
    }
    for (const t of app.td?.trust_deposits ?? []) {
      const mine = st.tds.get(n(t.corporation_id)) ?? { unrepaid: 0n, excluded: false }
      same(`trust deposit ${t.corporation_id} unrepaid`, mine.unrepaid, dec(t.unrepaid_slash))
      same(`trust deposit ${t.corporation_id} excluded`, mine.excluded, t.excluded === true)
    }
    for (const [c, t] of st.tds) {
      if (
        (t.unrepaid > 0n || t.excluded) &&
        !(app.td?.trust_deposits ?? []).some((x: any) => n(x.corporation_id) === c)
      )
        out.push(`trust deposit ${c}: only in the events`)
    }
    same('tu_peg_value', st.peg, dec(app.td?.tu_peg_value ?? app.td?.params?.tu_peg_value_genesis))
    return out
  }

  // Events

  private msgOf(ev: Ev, tx: TxR | null): any {
    if (ev.attrs.msg !== undefined) return JSON.parse(ev.attrs.msg)
    if (tx && ev.attrs.msg_index !== undefined) {
      const m = tx.msgs[Number(ev.attrs.msg_index)]
      if (m) return decodeMsg(m.url, m.value)
    }
    return {}
  }

  private scopes(vs: number, schema: number): string[] {
    const st = this.st
    const out = ['GLOBAL']
    const eco = st.ecoOf(schema)
    if (eco !== undefined && st.ecos.has(eco)) out.push(ekey('ECOSYSTEM', eco))
    out.push(ekey('CREDENTIAL_SCHEMA', schema))
    const corp = st.corpOf(vs)
    if (corp !== undefined) out.push(ekey('CORPORATION', corp))
    out.push(ekey('VERIFIABLE_SERVICE', vs))
    return out
  }

  private touch(...keys: string[]): void {
    for (const k of keys) this.touched.add(k)
  }

  private ensurePart(vs: number, schema: number, role: string): Part {
    const k = pkey(vs, schema, role)
    let p = this.st.parts.get(k)
    if (!p) {
      p = { vs, schema, role, tu: 0n, fiat: 0n, unrepaid: 0n, slashCount: 0, excluded: false, entries: new Set() }
      this.st.parts.set(k, p)
      const life: PartLife = { key: k, vs, schema, role, created: this.h, deleted: null }
      this.partLives.push(life)
      this.openParts.set(k, life)
      this.touch(...this.scopes(vs, schema))
    }
    return p
  }

  // A deposit with nothing left ends (EMPTIED)
  private emptyCheck(p: Part): void {
    if (p.entries.size > 0 || p.tu !== 0n || p.fiat !== 0n || p.unrepaid !== 0n || p.slashCount !== 0 || p.excluded)
      return
    const k = pkey(p.vs, p.schema, p.role)
    this.st.parts.delete(k)
    const life = this.openParts.get(k)
    if (life) life.deleted = this.h
    this.openParts.delete(k)
    this.touch(...this.scopes(p.vs, p.schema))
  }

  private deleteEntry(id: number, height: number): void {
    const e = this.st.entries.get(id)
    if (!e || e.deleted !== null) return
    e.deleted = height
    const life = this.entryLife.get(id)
    if (life) life.deleted = height
    const p = this.st.parts.get(pkey(e.vs, e.schema, e.role))
    if (p) {
      p.entries.delete(id)
      this.emptyCheck(p)
    }
  }

  private addEntry(e: Entry): void {
    this.st.entries.set(e.id, e)
    this.entryLife.set(e.id, {
      id: e.id,
      vs: e.vs,
      validator: e.validator,
      schema: e.schema,
      created: this.h,
      deleted: null,
    })
    this.ensurePart(e.vs, e.schema, e.role).entries.add(e.id)
  }

  private bump(keys: string[], metric: 'issued' | 'verified'): void {
    for (const k of keys) {
      const r = this.st.run.get(k) ?? { issued: 0n, verified: 0n }
      r[metric] += 1n
      this.st.run.set(k, r)
    }
  }

  private exchange(a: Record<string, string>, side: 'issuer' | 'verifier', metric: 'issued' | 'verified'): void {
    const st = this.st
    const schema = n(a.schema_id)
    const accId = n(a[`${side}_accreditation_id`])
    const vs = n(a[`${side}_vs_id`]) || (accId ? (st.entries.get(accId)?.vs ?? 0) : 0)
    const keys = ['GLOBAL', ekey('CREDENTIAL_SCHEMA', schema)]
    const eco = st.ecoOf(schema)
    if (eco !== undefined) keys.push(ekey('ECOSYSTEM', eco))
    if (accId) keys.push(ekey('ACCREDITATION', accId))
    if (vs) {
      keys.push(ekey('VERIFIABLE_SERVICE', vs))
      const corp = st.corpOf(vs)
      if (corp !== undefined) keys.push(ekey('CORPORATION', corp))
    }
    this.bump(keys, metric)
    this.touch(...keys)
  }

  private handle(ev: Ev, tx: TxR | null, height: number, ns: bigint): void {
    const st = this.st
    const a = ev.attrs
    if (ev.type === 'update_ecosystem') {
      const line = this.ecoVs.get(n(a.ecosystem_id)) ?? []
      line.push({ h: height, vs: n(a.vs_id) })
      this.ecoVs.set(n(a.ecosystem_id), line)
      return
    }
    if (!HANDLED.has(ev.type) || (ev.type === 'close_epoch' && ev.module !== 'td')) return
    this.dirty = true
    switch (ev.type) {
      case 'create_corporation':
        st.corps.set(n(a.corporation_id), n(a.vs_id))
        st.vss.set(n(a.vs_id), n(a.corporation_id))
        this.touch('GLOBAL')
        break
      case 'register_verifiable_service':
        st.vss.set(n(a.vs_id), n(a.corporation_id))
        this.touch('GLOBAL')
        break
      case 'create_ecosystem': {
        st.ecos.set(n(a.ecosystem_id), false)
        this.ecoVs.set(n(a.ecosystem_id), [{ h: height, vs: n(this.msgOf(ev, tx).vs_id) }])
        this.touch('GLOBAL', ekey('ECOSYSTEM', n(a.ecosystem_id)))
        break
      }
      case 'archive_ecosystem': {
        const archive = this.msgOf(ev, tx).archive === true
        st.ecos.set(n(a.ecosystem_id), archive)
        this.touch('GLOBAL', ekey('ECOSYSTEM', n(a.ecosystem_id)))
        break
      }
      case 'create_credential_schema': {
        const eco = n(this.msgOf(ev, tx).ecosystem_id)
        st.schemas.set(n(a.schema_id), { eco, archived: false })
        this.touch('GLOBAL', ekey('ECOSYSTEM', eco), ekey('CREDENTIAL_SCHEMA', n(a.schema_id)))
        break
      }
      case 'archive_credential_schema': {
        const s = st.schemas.get(n(a.schema_id))
        if (s) {
          s.archived = this.msgOf(ev, tx).archive === true
          this.touch('GLOBAL', ekey('ECOSYSTEM', s.eco), ekey('CREDENTIAL_SCHEMA', n(a.schema_id)))
        }
        break
      }
      case 'start_onboarding':
        this.addEntry({
          id: n(a.accreditation_id),
          schema: n(a.schema_id),
          role: a.role,
          vs: n(a.vs_id),
          validator: n(a.validator_accreditation_id) || null,
          from: null,
          until: null,
          deleted: null,
        })
        break
      case 'validate_onboarding': {
        const e = st.entries.get(n(a.accreditation_id))
        if (e) {
          e.from = timeOrNull(a.effective_from)
          e.until = timeOrNull(a.effective_until)
        }
        break
      }
      case 'withdraw_onboarding_request':
        if (a.outcome === 'deleted') this.deleteEntry(n(a.accreditation_id), height)
        break
      case 'create_root_accreditation':
      case 'self_create_accreditation': {
        const msg = this.msgOf(ev, tx)
        this.addEntry({
          id: n(a.accreditation_id),
          schema: n(a.schema_id),
          role: a.role,
          vs: n(a.vs_id),
          validator: n(a.validator_accreditation_id) || null,
          from: timeOrNull(a.effective_from) ?? timeOrNull(msg.effective_from) ?? ns,
          until: timeOrNull(msg.effective_until),
          deleted: null,
        })
        break
      }
      case 'set_accreditation_effective_until': {
        const e = st.entries.get(n(a.accreditation_id))
        if (e) e.until = timeOrNull(a.effective_until)
        break
      }
      case 'revoke_accreditation':
      case 'expire_accreditation':
        this.deleteEntry(n(a.accreditation_id), height)
        break
      case 'slash_participation_trust_deposit': {
        const p = st.parts.get(pkey(a.vs_id, a.schema_id, a.role))
        const tu = dec(a.tu_amount)
        if (p) {
          p.tu -= tu
          p.fiat -= dec(a.slashed_fiat)
          p.unrepaid += tu
          p.slashCount += 1
          p.excluded = p.excluded || bool(a.exclude)
        }
        const c = st.keyCum.get(pkey(a.vs_id, a.schema_id, a.role)) ?? emptyCum()
        c.events += 1n
        c.slashed += tu
        st.keyCum.set(pkey(a.vs_id, a.schema_id, a.role), c)
        this.touch(...this.scopes(n(a.vs_id), n(a.schema_id)))
        break
      }
      case 'set_participation_exclusion': {
        const excluded = bool(a.excluded)
        const p =
          st.parts.get(pkey(a.vs_id, a.schema_id, a.role)) ??
          (excluded ? this.ensurePart(n(a.vs_id), n(a.schema_id), a.role) : null)
        if (p) {
          p.excluded = excluded
          this.emptyCheck(p)
        }
        break
      }
      case 'credential_issuance':
        this.exchange(a, 'issuer', 'issued')
        break
      case 'credential_presentation':
        this.exchange(a, 'verifier', 'verified')
        break
      case 'mint_trust_units': {
        const p = this.ensurePart(n(a.vs_id), n(a.schema_id), a.role)
        p.tu += dec(a.minted_tu)
        p.fiat += dec(a.minted_fiat)
        break
      }
      case 'slash_trust_deposit': {
        const corp = n(a.corporation_id)
        const t = st.tds.get(corp) ?? { unrepaid: 0n, excluded: false }
        t.unrepaid += dec(a.tu_amount)
        t.excluded = t.excluded || bool(a.exclude)
        st.tds.set(corp, t)
        const c = st.net.get(corp) ?? emptyCum()
        c.events += 1n
        c.slashed += dec(a.tu_amount)
        st.net.set(corp, c)
        this.touch('GLOBAL', ekey('CORPORATION', corp))
        break
      }
      case 'repay_slash': {
        const corp = n(a.corporation_id)
        const debt = dec(a.debt_tu)
        if (a.vs_id !== undefined && a.schema_id !== undefined && a.role !== undefined) {
          const k = pkey(a.vs_id, a.schema_id, a.role)
          const p = st.parts.get(k)
          if (p) {
            p.tu += debt
            p.fiat += dec(a.debt_fiat)
            p.unrepaid -= debt
          }
          const c = st.keyCum.get(k) ?? emptyCum()
          c.repaid += debt
          st.keyCum.set(k, c)
          this.touch(...this.scopes(n(a.vs_id), n(a.schema_id)))
        } else {
          const t = st.tds.get(corp) ?? { unrepaid: 0n, excluded: false }
          t.unrepaid -= debt
          st.tds.set(corp, t)
          const c = st.net.get(corp) ?? emptyCum()
          c.repaid += debt
          st.net.set(corp, c)
          this.touch('GLOBAL', ekey('CORPORATION', corp))
        }
        break
      }
      case 'set_corporation_exclusion': {
        const t = st.tds.get(n(a.corporation_id)) ?? { unrepaid: 0n, excluded: false }
        t.excluded = bool(a.excluded)
        st.tds.set(n(a.corporation_id), t)
        break
      }
      case 'close_epoch':
        if (ev.module === 'td' && a.tu_peg_value !== undefined) st.peg = dec(a.tu_peg_value)
        break
      default:
    }
  }

  private applyBlock(block: BlockR): void {
    for (const tx of block.txs) {
      if (tx.code !== 0) continue
      for (const ev of tx.events) this.handle(ev, tx, block.height, block.ns)
    }
    for (const ev of block.finalize) this.handle(ev, null, block.height, block.ns)
  }

  // Computation of the metrics from the state

  private isActive(e: Entry, ns: bigint): boolean {
    const st = this.st
    if (e.deleted !== null || e.from === null || e.from > ns) return false
    if (e.until !== null && e.until <= ns) return false
    const p = st.parts.get(pkey(e.vs, e.schema, e.role))
    if (p && (p.unrepaid > 0n || p.excluded)) return false
    const corp = st.corpOf(e.vs)
    const t = corp === undefined ? undefined : st.tds.get(corp)
    return !(t && (t.unrepaid > 0n || t.excluded))
  }

  private compute(ns: bigint): Map<string, Vec> {
    const st = this.st
    const out = new Map<string, Vec>()
    const v = (k: string): Vec => {
      let x = out.get(k)
      if (!x) {
        x = zero()
        out.set(k, x)
      }
      return x
    }
    const g = v('GLOBAL')
    for (const id of st.corps.keys()) {
      v(ekey('CORPORATION', id))
      g[M.corporations] += 1n
    }
    for (const id of st.vss.keys()) {
      v(ekey('VERIFIABLE_SERVICE', id))
      g[M.verifiable_services] += 1n
    }
    for (const [id, archived] of st.ecos) {
      const x = v(ekey('ECOSYSTEM', id))
      x[archived ? M.archived_ecosystems : M.active_ecosystems] += 1n
      g[archived ? M.archived_ecosystems : M.active_ecosystems] += 1n
    }
    for (const [id, s] of st.schemas) {
      const x = v(ekey('CREDENTIAL_SCHEMA', id))
      const m = s.archived ? M.archived_schemas : M.active_schemas
      x[m] += 1n
      g[m] += 1n
      if (st.ecos.has(s.eco)) v(ekey('ECOSYSTEM', s.eco))[m] += 1n
    }
    const addAll = (keys: string[], index: number, by: bigint): void => {
      for (const k of keys) v(k)[index] += by
    }
    for (const e of st.entries.values()) {
      const acc = v(ekey('ACCREDITATION', e.id))
      const p = st.parts.get(pkey(e.vs, e.schema, e.role))
      acc[M.tu] = p ? p.tu : 0n
      if (this.isActive(e, ns)) {
        const role = ROLE_NAMES.indexOf(e.role as any)
        const keys = this.scopes(e.vs, e.schema)
        const seen = new Set<number>([e.id])
        let cur = e.validator
        let guard = 0
        while (cur !== null && !seen.has(cur) && st.entries.has(cur) && guard++ < ANC_LIMIT) {
          keys.push(ekey('ACCREDITATION', cur))
          seen.add(cur)
          cur = st.entries.get(cur)?.validator ?? null
        }
        addAll(keys, M.accreditations, 1n)
        if (role >= 0) addAll(keys, ACC_ROLE + role, 1n)
      }
    }
    for (const p of st.parts.values()) {
      const keys = this.scopes(p.vs, p.schema)
      addAll(keys, M.participations, 1n)
      addAll(keys, M.tu, p.tu)
      const role = ROLE_NAMES.indexOf(p.role as any)
      if (role >= 0) addAll(keys, PART_ROLE + role, 1n)
    }
    const cum = (keys: string[], c: Cum): void => {
      addAll(keys, M.ecosystem_slash_events, c.events)
      addAll(keys, M.ecosystem_slashed_tu, c.slashed)
      addAll(keys, M.ecosystem_repaid_tu, c.repaid)
    }
    for (const [k, c] of st.keyCum) {
      const [vs, schema] = k.split('/')
      cum(this.scopes(n(vs), n(schema)), c)
    }
    for (const e of st.entries.values()) {
      const c = st.keyCum.get(pkey(e.vs, e.schema, e.role))
      if (c) cum([ekey('ACCREDITATION', e.id)], c)
    }
    for (const [corp, c] of st.net) {
      for (const k of ['GLOBAL', ekey('CORPORATION', corp)]) {
        const x = v(k)
        x[M.network_slash_events] += c.events
        x[M.network_slashed_tu] += c.slashed
        x[M.network_repaid_tu] += c.repaid
      }
    }
    for (const [k, r] of st.run) {
      const x = v(k)
      x[M.issued] = r.issued
      x[M.verified] = r.verified
    }
    g[M.fiat_value] = (g[M.tu] * st.peg) / D18
    return out
  }

  // Per-block recomputation, and the change points of every entity
  private finish(block: BlockR): void {
    const st = this.st
    const active = new Map<number, boolean>()
    let activeChanged = false
    for (const e of st.entries.values()) {
      const a = this.isActive(e, block.ns)
      active.set(e.id, a)
      if ((this.prevActive.get(e.id) ?? false) !== a) {
        activeChanged = true
        // an applied count flip is a change in scope for the hierarchy of the entry even when the totals cancel
        this.touch(...this.scopes(e.vs, e.schema))
        const seen = new Set<number>([e.id])
        let cur = e.validator
        while (cur !== null && !seen.has(cur) && st.entries.has(cur)) {
          this.touch(ekey('ACCREDITATION', cur))
          seen.add(cur)
          cur = st.entries.get(cur)?.validator ?? null
        }
      }
    }
    if (this.dirty || activeChanged) {
      const cur = this.compute(block.ns)
      for (const [k, vec] of cur) {
        if (!this.created.has(k)) this.created.set(k, block.height)
        const before = this.prev.get(k)
        const changed = before ? vec.some((x, i) => x !== before[i]) : vec.some((x) => x !== 0n)
        if (changed || this.touched.has(k)) {
          let pts = this.series.get(k)
          if (!pts) {
            pts = []
            this.series.set(k, pts)
          }
          pts.push({ h: block.height, v: vec })
        }
      }
      this.prev = cur
    }
    this.prevActive = active
    this.touched = new Set()
    this.dirty = false
    this.pegAt.set(block.height, st.peg)
  }

  // Queries

  ownerOfVs(vs: number): number | undefined {
    return this.st.vss.get(vs)
  }

  ecoOfSchema(schema: number): number | undefined {
    return this.st.schemas.get(schema)?.eco
  }

  schemaIds(): number[] {
    return [...this.st.schemas.keys()]
  }

  vsIds(): number[] {
    return [...this.st.vss.keys()]
  }

  ecoVsAt(eco: number, height: number): number | undefined {
    let r: number | undefined
    for (const x of this.ecoVs.get(eco) ?? []) {
      if (x.h > height) break
      r = x.vs
    }
    return r
  }

  zeros = zero()

  valueAt(ek: string, height: number): Vec {
    const pts = this.series.get(ek)
    if (!pts) return this.zeros
    let r: Vec = this.zeros
    for (const p of pts) {
      if (p.h > height) break
      r = p.v
    }
    return r
  }

  exists(ek: string, height: number): boolean {
    const c = this.created.get(ek)
    return c !== undefined && c <= height
  }

  idsOf(kind: Kind): string[] {
    return [...this.created.keys()].filter((k) => kindOf(k) === kind).map((k) => idOf(k) as string)
  }

  timeAt(height: number): bigint {
    const t = this.times.get(height)
    if (t === undefined) throw new Error(`height ${height} is not in the recordings`)
    return t
  }

  heights(): number[] {
    return [...this.times.keys()].sort((a, b) => a - b)
  }

  private bucketsOf(ek: string, g: Granularity): { start: bigint; pts: Point[] }[] {
    const key = `${ek}|${g}`
    const hit = this.cached.get(key)
    if (hit) return hit
    const out: { start: bigint; pts: Point[] }[] = []
    for (const p of this.series.get(ek) ?? []) {
      const start = bucketStart(g, this.timeAt(p.h))
      const last = out[out.length - 1]
      if (last && last.start === start) last.pts.push(p)
      else out.push({ start, pts: [p] })
    }
    this.cached.set(key, out)
    return out
  }

  // The rows of an entity as of height H: a bucket holds only the changes up to H, and a bucket with none does
  // not exist
  rowsAt(ek: string, g: Granularity, height: number): BucketRow[] {
    const rows: BucketRow[] = []
    let before: Vec | null = null
    for (const b of this.bucketsOf(ek, g)) {
      const pts = b.pts.filter((p) => p.h <= height)
      if (pts.length === 0) break
      const cumulative = pts[pts.length - 1].v
      rows.push({
        start: b.start,
        firstHeight: pts[0].h,
        lastHeight: pts[pts.length - 1].h,
        cumulative,
        delta: before ? cumulative.map((x, i) => x - before![i]) : cumulative.slice(),
      })
      before = cumulative
    }
    return rows
  }

  rowAt(ek: string, g: Granularity, start: bigint, height: number): BucketRow | null {
    return this.rowsAt(ek, g, height).find((r) => r.start === start) ?? null
  }

  // Rows created at each block ordered by granularity, entity type, numeric id
  rowOrder(ek: string, g: Granularity, row: BucketRow): [number, number, number, number] {
    const kind = kindOf(ek)
    return [row.firstHeight, GRANULARITIES.indexOf(g), KINDS.indexOf(kind), Number(idOf(ek) ?? 0)]
  }

  // The rows of the tiling or of one granularity inside [from, until) as of H
  rangeRows(
    ek: string,
    g: Granularity | null,
    from: bigint,
    until: bigint,
    height: number
  ): { g: Granularity; row: BucketRow }[] {
    const out: { g: Granularity; row: BucketRow }[] = []
    if (g === null) {
      const tiles: Tile[] = tiling(from, until)
      for (const t of tiles) {
        const row = this.rowAt(ek, t.g, t.start, height)
        if (row) out.push({ g: t.g, row })
      }
    } else {
      for (const row of this.rowsAt(ek, g, height)) if (row.start >= from && row.start < until) out.push({ g, row })
    }
    return out
  }
}

// Expected response objects

const num = (x: bigint): number => Number(x)

export function entryFields(vec: Vec, prefix: string, role = false): Record<string, number | string> {
  const out: Record<string, number | string> = {}
  for (const [i, m] of METRICS.entries()) {
    out[`${prefix}${m}`] = DECIMAL_METRICS.has(m) ? decOut(vec[i]) : num(vec[i])
  }
  if (role) {
    for (const [i, r] of ROLE_NAMES.entries()) {
      out[`accreditations_${r.toLowerCase()}`] = num(vec[ACC_ROLE + i])
      out[`participations_${r.toLowerCase()}`] = num(vec[PART_ROLE + i])
    }
  }
  return out
}

// The inapplicable cells of the table are zero by scope; the vectors already hold them as zero, so the entry shows
// them as it computed them. fiat_value is the only metric kept for GLOBAL alone.
export function statsEntry(ek: string, g: Granularity, row: BucketRow): Record<string, unknown> {
  const out: Record<string, unknown> = {
    granularity: g,
    timestamp: renderNs(row.start),
    entity_type: kindOf(ek),
    entity_id: idOf(ek),
  }
  Object.assign(out, entryFields(row.cumulative, 'cumulative_'), entryFields(row.delta, 'delta_'))
  return out
}

export function snapshot(o: StatsOracle, ek: string, height: number): Record<string, unknown> {
  const vec = o.valueAt(ek, height)
  const out: Record<string, unknown> = {
    entity_type: kindOf(ek),
    entity_id: idOf(ek),
    block_height: String(height),
    timestamp: renderNs(o.timeAt(height)),
  }
  const f = entryFields(vec, '', true)
  Object.assign(out, f)
  return out
}

export const roleCount = (vec: Vec, role: string): number =>
  role === 'ANY' ? num(vec[M.accreditations]) : num(vec[ACC_ROLE + ROLE_NAMES.indexOf(role as any)])

export { nextBucket }

const oracles = new Map<string, StatsOracle>()
export function oracleOf(name: string, files: string[]): StatsOracle {
  let o = oracles.get(name)
  if (!o) {
    o = new StatsOracle(files.map((f) => loadChain(f)))
    oracles.set(name, o)
  }
  return o
}
