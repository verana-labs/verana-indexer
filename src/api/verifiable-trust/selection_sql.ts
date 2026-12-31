// The selection of a selector as SQL over (entry, DID) pairs at a block: the same sets as `select`, evaluated by the
// database for every stored envelope instead of by the evaluator block after block. Bindings are named.
import { pgArray } from '../../core/pg_array'
import { normaliseAccount } from './selection'
import type { Selector } from './types'

export interface Bindings {
  [name: string]: unknown
}

// A pair's columns and the block it is judged at: `h` is a height, `t` the time of that block
export interface PairAt {
  vs: string
  did: string
  h: string
  t: string
}

export interface SelectionSql {
  // every indexed DID: no condition
  all: boolean
  // boolean over the pair at its block
  where: string
  // entries the selection can ever reach, as a subquery of `vs_id`; null when it cannot be narrowed
  reach: string | null
  bindings: Bindings
}

let counter = 0
const alias = (prefix: string): string => `${prefix}${++counter % 1_000_000}`

export const live = (a: string, h: string): string =>
  `${a}.valid_from <= ${h} AND (${a}.valid_to IS NULL OR ${a}.valid_to > ${h})`

export const entryAt = (vs: string, h: string): string => {
  const s = alias('s')
  return `EXISTS (SELECT 1 FROM verifiable_service_v ${s} WHERE ${s}.entry_id = ${vs} AND ${live(s, h)})`
}

// The entry holds the DID as its current identifier or as a former one inside its window at the block
export function matchesAt({ vs, did, h, t }: PairAt): string {
  const r = alias('r')
  return `(${entryAt(vs, h)} AND EXISTS (SELECT 1 FROM vid_history ${r} WHERE ${r}.vs_id = ${vs} AND ${r}.vid = ${did}
    AND ${r}.acquired_height <= ${h} AND (${r}.replaced_height IS NULL OR ${r}.replaced_height > ${h} OR ${r}.transition_until > ${t})))`
}

// The DID matches no entry at the block and the entry held it last: the pair Resolve evaluates with `match` null
function lastHolderAt({ vs, did, h, t }: PairAt): string {
  const m = alias('m')
  const x = alias('x')
  const n = alias('n')
  return `(NOT EXISTS (SELECT 1 FROM vid_history ${m} WHERE ${m}.vid = ${did}
      AND ${m}.acquired_height <= ${h} AND (${m}.replaced_height IS NULL OR ${m}.replaced_height > ${h} OR ${m}.transition_until > ${t}))
    AND ${vs} = (SELECT ${x}.vs_id FROM vid_history ${x} WHERE ${x}.vid = ${did} AND ${x}.acquired_height <= ${h}
      ORDER BY COALESCE(${x}.transition_until, ${x}.replaced_at) DESC, (SELECT min(${n}.id) FROM vid_history ${n} WHERE ${n}.vs_id = ${x}.vs_id AND ${n}.id > ${x}.id) DESC
      LIMIT 1))`
}

// The pair is one Resolve evaluates at the block: the entry matches the DID, or the DID matches none and the entry held it last
export const pairAt = (at: PairAt): string => `(CASE WHEN ${matchesAt(at)} THEN true ELSE ${lastHolderAt(at)} END)`

// An entry that holds a live Accreditation entry whose validator is a live entry of an entry `inSet` accepts
function childOf(vs: string, h: string, inSet: (vs: string) => string): string {
  const c = alias('c')
  const v = alias('v')
  return `EXISTS (SELECT 1 FROM accreditation_v ${c} JOIN accreditation_v ${v} ON ${v}.entry_id = ${c}.validator_accreditation_id
    WHERE ${c}.vs_id = ${vs} AND ${live(c, h)} AND ${live(v, h)} AND NOT ${c}.deleted AND NOT ${v}.deleted AND ${inSet(`${v}.vs_id`)})`
}

// A `vtjscs` has listed the record from a block at or before `h`
function listedAt(p: string, h: string): string {
  const r = alias('lr')
  const l = alias('lf')
  return `EXISTS (SELECT 1 FROM vtjsc_record_v ${r} CROSS JOIN LATERAL jsonb_each_text(${r}.listed_from) ${l}
    WHERE ${r}.url_digest = ${p}.url_digest AND ${r}.url = ${p}.url AND ${live(r, h)} AND CAST(${l}.value AS int8) <= ${h})`
}

// DIDs presenting a credential of `:schemas` at block `h`: by the record, or by the stored schema while it is unlisted
export function presentingDids(h: string, t: string, did: string | null): string {
  const from = (p: string, e: string): string => `FROM resolver_presented_vtjsc ${p}
    JOIN did_evaluation_v ${e} ON ${e}.did = ${p}.did AND ${e}.valid_from = ${p}.eval_from AND ${live(e, h)}
      AND ${e}.did_document_fetched_height IS NOT NULL`
  const signed = (p: string): string => `(${p}.keys_end_ns IS NULL OR ${p}.keys_end_ns > ${t})`
  const only = (p: string): string => (did === null ? '' : ` AND ${p}.did = ${did}`)
  const p = alias('p')
  const r = alias('rec')
  const s = alias('cs')
  const q = alias('p')
  const u = alias('cs')
  return `SELECT ${p}.did ${from(p, alias('e'))}
    JOIN vtjsc_record_v ${r} ON ${r}.url_digest = ${p}.url_digest AND ${r}.url = ${p}.url AND ${live(r, h)} AND ${r}.resolves
      AND ${r}.vpr_schema_id = ${p}.schema_id AND ${r}.vpr_schema_id = ANY(CAST(:schemas AS int8[]))
    JOIN credential_schema_v ${s} ON ${s}.entry_id = ${r}.vpr_schema_id AND ${live(s, h)}
      AND ${s}.json_schema_digest_sri = ${r}.digest_sri
    WHERE ${signed(p)}${only(p)} AND (NOT ${p}.unlisted OR ${listedAt(p, h)})
    UNION ALL
    SELECT ${q}.did ${from(q, alias('e'))}
    JOIN credential_schema_v ${u} ON ${u}.entry_id = ${q}.unlisted_schema_id AND ${live(u, h)}
    WHERE ${q}.unlisted AND ${q}.unlisted_schema_id = ANY(CAST(:schemas AS int8[]))
      AND ${signed(q)}${only(q)} AND NOT ${listedAt(q, h)}`
}

// Presents a credential of one of `:schemas` itself, at the block
export const presentsAt = (did: string, h: string, t: string): string =>
  `EXISTS (SELECT 1 FROM (${presentingDids(h, t, did)}) ${alias('pd')})`

// The same for a search over every DID: a semi-join that can start from the rows of the schemas
export const presentsAmong = (did: string, h: string, t: string): string => `${did} IN (${presentingDids(h, t, null)})`

// One row at most per DID, so that a page window is tested row by row
export const presentsLateral = (did: string, h: string, t: string): string =>
  `(SELECT 1 FROM (${presentingDids(h, t, did)}) ${alias('pd')} LIMIT 1)`

// The entry's current identifier at the block is a DID that presents one of the schemas
export function presenterAt(vs: string, did: string, h: string, t: string): string {
  const s = alias('s')
  return `EXISTS (SELECT 1 FROM verifiable_service_v ${s} WHERE ${s}.entry_id = ${vs} AND ${s}.vid = ${did}
    AND ${live(s, h)} AND ${presentsAt(`${s}.vid`, h, t)})`
}

// `prev`: the block before counts too (vsAccounts, schemaIds), when it is indexed
export function selectionSql(selector: Selector, at: PairAt, options: { prev: boolean }): SelectionSql {
  const bindings: Bindings = {}
  const { vs, did, h, t } = at
  const prevH = `(${h} - 1)`
  const prevOk = `EXISTS (SELECT 1 FROM blocks pb WHERE pb.height = ${prevH})`
  const unionGiven = selector.dids !== undefined || selector.vsAccounts !== undefined
  const schemas = selector.schemaIds !== undefined && selector.schemaIds.length > 0
  if (!unionGiven && selector.corporationId === undefined && selector.schemaIds === undefined) {
    return { all: true, where: 'true', reach: null, bindings }
  }
  // a pair is selected through its DID as the pair Resolve evaluates (the last holder of a DID that matches none
  // included), through its entry as one of the entry's identifiers; both at the block or at the block before
  const prevT = `(SELECT time_ns FROM blocks WHERE height = ${prevH})`
  const atPrev: PairAt = { ...at, h: prevH, t: prevT }
  const pmDid = options.prev ? `(${pairAt(at)} OR (${prevOk} AND ${pairAt(atPrev)}))` : pairAt(at)
  const pmEntry = options.prev ? `(${matchesAt(at)} OR (${prevOk} AND ${matchesAt(atPrev)}))` : matchesAt(at)

  // base entry sets, tested at a block of the expression `at`
  const didBase = (e: string, hh: string): string => {
    const r = alias('r')
    const time = hh === prevH ? prevT : t
    return `(EXISTS (SELECT 1 FROM vid_history ${r} WHERE ${r}.vs_id = ${e} AND ${r}.vid = ANY(CAST(:dids AS text[]))
      AND ${r}.acquired_height <= ${hh}
      AND (${r}.replaced_height IS NULL OR ${r}.replaced_height > ${hh} OR ${r}.transition_until > ${time}))
      AND ${entryAt(e, hh)})`
  }
  const accountBase = (e: string): string => {
    const s = alias('s')
    const s2 = alias('s')
    const prev = options.prev
      ? ` OR (${prevOk} AND EXISTS (SELECT 1 FROM verifiable_service_v ${s2} WHERE ${s2}.entry_id = ${e}
          AND ${s2}.vs_account = ANY(CAST(:accounts AS text[])) AND ${live(s2, prevH)}))`
      : ''
    return `(EXISTS (SELECT 1 FROM verifiable_service_v ${s} WHERE ${s}.entry_id = ${e}
      AND ${s}.vs_account = ANY(CAST(:accounts AS text[])) AND ${live(s, h)})${prev})`
  }
  const ownedAt = (e: string, hh: string): string => {
    const s = alias('s')
    return `EXISTS (SELECT 1 FROM verifiable_service_v ${s} WHERE ${s}.entry_id = ${e}
      AND ${s}.corporation_id = CAST(:corporation AS int8) AND ${live(s, hh)})`
  }
  // owned at the block or at the block before
  const corporationBase = (e: string): string =>
    options.prev ? `(${ownedAt(e, h)} OR (${prevOk} AND ${ownedAt(e, prevH)}))` : ownedAt(e, h)
  // the one hop down the tree, read at the block or at the block before
  const hop = (inSet: (e: string, hh: string) => string): string => {
    const now = childOf(vs, h, (e) => inSet(e, h))
    return options.prev ? `(${now} OR (${prevOk} AND ${childOf(vs, prevH, (e) => inSet(e, prevH))}))` : now
  }

  const branches: string[] = []
  if (selector.dids !== undefined) {
    bindings.dids = pgArray(selector.dids)
    branches.push(`(${did} = ANY(CAST(:dids AS text[])) OR (${hop(didBase)} AND ${pmEntry}))`)
  }
  if (selector.vsAccounts !== undefined) {
    bindings.accounts = pgArray([...new Set(selector.vsAccounts.map(normaliseAccount))])
    branches.push(`((${accountBase(vs)} OR ${hop(accountBase)}) AND ${pmEntry})`)
  }
  let base: string
  if (unionGiven) {
    const corporation =
      selector.corporationId === undefined ? '' : ` AND (${corporationBase(vs)} OR ${hop(ownedAt)}) AND ${pmEntry}`
    base = `(${pmDid} AND (${branches.join(' OR ')})${corporation})`
  } else if (selector.corporationId !== undefined) {
    base = `(${pmEntry} AND (${corporationBase(vs)} OR ${hop(ownedAt)}))`
  } else base = 'false'
  if (selector.corporationId !== undefined) bindings.corporation = selector.corporationId

  const parts = [base]
  if (schemas) {
    bindings.schemas = pgArray(selector.schemaIds as string[])
    const cur = presenterAt(vs, did, h, t)
    const prev = options.prev ? ` OR (${prevOk} AND ${presenterAt(vs, did, prevH, prevT)})` : ''
    parts.push(`(${cur}${prev})`)
  }
  return { all: false, where: parts.join(' OR '), reach: reachOf(selector, schemas), bindings }
}

// The entries any block of any range could select, ignoring windows: narrows the envelopes read
function reachOf(selector: Selector, schemas: boolean): string {
  const hop = (set: string): string =>
    `SELECT c.vs_id FROM accreditation_v c JOIN accreditation_v v ON v.entry_id = c.validator_accreditation_id
       WHERE v.vs_id IN (${set})`
  const withHop = (set: string): string => `${set} UNION ${hop(set)}`
  const unions: string[] = []
  if (selector.dids !== undefined)
    unions.push(withHop('SELECT vs_id FROM vid_history WHERE vid = ANY(CAST(:dids AS text[]))'))
  if (selector.vsAccounts !== undefined) {
    unions.push(withHop('SELECT entry_id FROM verifiable_service_v WHERE vs_account = ANY(CAST(:accounts AS text[]))'))
  }
  const corporation =
    selector.corporationId === undefined
      ? null
      : withHop('SELECT entry_id FROM verifiable_service_v WHERE corporation_id = CAST(:corporation AS int8)')
  let base: string | null = null
  if (unions.length > 0) {
    base = unions.map((u) => `(${u})`).join(' UNION ')
    if (corporation) base = `(${base}) INTERSECT (${corporation})`
  } else if (corporation) base = corporation
  const out: string[] = []
  if (base) out.push(`(${base})`)
  if (schemas) {
    out.push(`(SELECT s.entry_id FROM verifiable_service_v s WHERE s.vid IN (
      SELECT p.did FROM resolver_presented_vtjsc p
      WHERE p.schema_id = ANY(CAST(:schemas AS int8[]))
      UNION ALL
      SELECT q.did FROM resolver_presented_vtjsc q
      WHERE q.unlisted_schema_id = ANY(CAST(:schemas AS int8[]))))`)
  }
  return out.length === 0 ? 'SELECT CAST(NULL AS int8) WHERE false' : out.join(' UNION ')
}
