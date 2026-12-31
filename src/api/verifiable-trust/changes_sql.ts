// The blocks of a range whose stored envelopes a selector selects, found by the database: a page costs a fixed number
// of statements whatever the length of the gap
import { pgArray } from '../../core/pg_array'
import type { Db } from '../../core/types'
import { toRowNumber } from '../../core/types'
import {
  type BlockRecord,
  expandRecord,
  type PairEnvelope,
  type PairRef,
  type StoredTrigger,
} from '../../resolver/stream'
import { type Reliance, relianceOf } from './issuers_sql'
import { type Bindings, entryAt, matchesAt, type SelectionSql, selectionSql } from './selection_sql'
import type { ChangedBlock, ChangedPage, Selector } from './types'

type Row = Record<string, unknown>

// Candidate blocks read per statement
const CHUNK = 1000

// The pair columns the selection is judged on
const AT = { vs: 'k.vs_id', did: 'k.did', h: 'k.height', t: 'kb.time_ns' }

const json = (v: unknown): unknown => (typeof v === 'string' ? JSON.parse(v) : v)

const live = (a: string, h: string): string =>
  `${a}.valid_from <= ${h} AND (${a}.valid_to IS NULL OR ${a}.valid_to > ${h})`

// Blocks of the range holding a stored bit of the channels, from the entries the selection can reach
const HEIGHTS = (reach: string | null, withBits = true): string => `
  SELECT e.height FROM resolver_envelope e
  WHERE e.height BETWEEN CAST(:lo AS int8) AND CAST(:hi AS int8)
    ${withBits ? 'AND jsonb_exists_any(e.channels, CAST(:bits AS text[]))' : ''}
    ${reach ? `AND e.vs_id IN (${reach})` : ''}
  UNION
  SELECT c.height FROM resolver_envelope_corp c
  WHERE c.height BETWEEN CAST(:lo AS int8) AND CAST(:hi AS int8)
    ${withBits ? 'AND c.channel = ANY(CAST(:bits AS text[]))' : ''}
    ${
      reach
        ? `AND EXISTS (SELECT 1 FROM verifiable_service_v rs WHERE rs.corporation_id = c.corporation_id AND rs.entry_id IN (${reach}))`
        : ''
    }`

// Every stored (entry, DID) pair of those blocks: the pair rows and the pairs the corporation-wide rows stand for
const CANDIDATES = (reach: string | null, withBits = true): string => `
  SELECT e.height, e.vs_id, e.did FROM resolver_envelope e
  WHERE e.height BETWEEN CAST(:lo AS int8) AND CAST(:hi AS int8)
    ${withBits ? 'AND jsonb_exists_any(e.channels, CAST(:bits AS text[]))' : ''}
    ${reach ? `AND e.vs_id IN (${reach})` : ''}
  UNION
  SELECT c.height, s.entry_id, r.vid FROM resolver_envelope_corp c
  JOIN blocks cb ON cb.height = c.height
  JOIN verifiable_service_v s ON s.corporation_id = c.corporation_id AND ${live('s', 'c.height')}
  JOIN vid_history r ON r.vs_id = s.entry_id AND r.acquired_height <= c.height
    AND (r.replaced_height IS NULL OR r.replaced_height > c.height OR r.transition_until > cb.time_ns)
  WHERE c.height BETWEEN CAST(:lo AS int8) AND CAST(:hi AS int8)
    ${withBits ? 'AND c.channel = ANY(CAST(:bits AS text[]))' : ''}
    ${reach ? `AND s.entry_id IN (${reach})` : ''}`

// The pairs (e, q) that bind `includeIssuers`: entry q is e itself or an issuer e relies on (see issuers_sql.ts), as
// arrays for the statements below; the entries q alone select the envelopes that can matter
const reliance = (r: Reliance): { ue: string; uq: string; closure: string } => ({
  ue: pgArray(r.pairs.map((p) => p[0])),
  uq: pgArray(r.pairs.map((p) => p[1])),
  closure: pgArray(r.closure),
})
const CLOSURE = 'SELECT unnest(CAST(:closure AS int8[]))'
const PAIRS = 'unnest(CAST(:ue AS int8[]), CAST(:uq AS int8[])) AS u(e, q)'

// The selector's own condition over the identifiers of an entry `u.e` at the block of the candidate
const DEPENDENT = { vs: 'u.e', did: 'o.vid', h: 'k.height', t: 'kb.time_ns' }

// The same, for the blocks `hs` of the statement below
const SEEDED = { vs: 'u.e', did: 'o.vid', h: 'hs.height', t: 'sb.time_ns' }

// Candidate blocks of the first statement of the issuer search; each next one reads four times as many, up to the cap
const ISSUER_CHUNK = 1000
const ISSUER_CHUNK_MAX = 32000

// Whether the pair (r.h, r.e) of `reached` holds a candidate envelope; a probe per pair, not a join of two row sets the
// planner takes for tiny
const HELD = (withBits: boolean): string => `r.e IN (${CLOSURE}) AND (
    EXISTS (SELECT 1 FROM resolver_envelope e WHERE e.height = r.h AND e.vs_id = r.e
      ${withBits ? 'AND jsonb_exists_any(e.channels, CAST(:bits AS text[]))' : ''})
    OR EXISTS (SELECT 1 FROM resolver_envelope_corp c
      JOIN blocks cb ON cb.height = c.height
      JOIN verifiable_service_v s ON s.corporation_id = c.corporation_id AND s.entry_id = r.e AND ${live('s', 'c.height')}
      JOIN vid_history v ON v.vs_id = s.entry_id AND v.acquired_height <= c.height
        AND (v.replaced_height IS NULL OR v.replaced_height > c.height OR v.transition_until > cb.time_ns)
      WHERE c.height = r.h ${withBits ? 'AND c.channel = ANY(CAST(:bits AS text[]))' : ''}))`

// The pairs (height, entry) the selector reaches at the blocks that hold a candidate envelope: the entries it selects
// there, and the entries they rely on there. An entry relies on the entries that hold an issuer DID of an evaluation
// of one of its identifiers, the evaluation in force at the block or at the block before. The statement leaves the
// transitive step to the database, one block at a time, so what an earlier block relied on does not count.
const reliedAt = (where: string, candidates: string): string => `WITH RECURSIVE
  hs AS MATERIALIZED (SELECT DISTINCT k.height FROM (${candidates}) k),
  reached(h, e) AS (
    SELECT DISTINCT hs.height, u.e FROM hs JOIN blocks sb ON sb.height = hs.height
      CROSS JOIN (SELECT DISTINCT e FROM unnest(CAST(:ue AS int8[])) AS d(e)) u
      JOIN vid_history o ON o.vs_id = u.e
      WHERE ${where}
    UNION
    SELECT r.h, m.vs_id FROM reached r
      CROSS JOIN LATERAL (SELECT hh.height, hb.time_ns FROM (VALUES (r.h), (r.h - 1)) hh(height)
                          JOIN blocks hb ON hb.height = hh.height) x
      JOIN vid_history o ON o.vs_id = r.e AND o.acquired_height <= x.height
        AND (o.replaced_height IS NULL OR o.replaced_height > x.height OR o.transition_until > x.time_ns)
      JOIN did_evaluation_v ev ON ev.did = o.vid AND ${live('ev', 'x.height')}
        AND ev.did_document_fetched_height IS NOT NULL
      JOIN resolver_issuer_did i ON i.did = ev.did AND i.eval_from = ev.valid_from
      JOIN vid_history m ON m.vid = i.issuer_did AND m.acquired_height <= x.height
        AND (m.replaced_height IS NULL OR m.replaced_height > x.height OR m.transition_until > x.time_ns)
      WHERE ${entryAt('o.vs_id', 'x.height')} AND ${entryAt('m.vs_id', 'x.height')}
  )`

// The blocks of the range, ascending, that hold an envelope of an entry the selector selects there or of an issuer it
// relies on there: the blocks the evaluator selects, found by the database. The reverse index of issuers gives the
// entries that can matter at all; each block then keeps the entries it relies on at that block.
// Null when the selector cannot be narrowed.
export async function issuerHeights(
  db: Db,
  selector: Selector,
  bits: readonly string[] | null,
  from: number,
  to: number,
  limit: number
): Promise<number[] | null> {
  const sel = selectionSql(selector, SEEDED, { prev: true })
  if (sel.all || sel.reach === null) return null
  const found: number[] = []
  const bind: Bindings = {
    ...sel.bindings,
    ...reliance(await relianceOf(db, sel.reach, sel.bindings)),
    ...(bits === null ? {} : { bits: pgArray(bits) }),
    hi: String(to),
  }
  let size = ISSUER_CHUNK
  for (let lo = from; lo <= to && found.length < limit; size = Math.min(size * 4, ISSUER_CHUNK_MAX)) {
    const { rows: cands } = (await db.raw(
      `SELECT height FROM (${HEIGHTS(CLOSURE, bits !== null)}) h GROUP BY height ORDER BY height LIMIT ${size}`,
      { ...bind, lo: String(lo) }
    )) as { rows: Row[] }
    if (cands.length === 0) break
    const last = toRowNumber(cands[cands.length - 1].height as string)
    const candidates = CANDIDATES(CLOSURE, bits !== null)
    const { rows } = (await db.raw(
      `${reliedAt(sel.where, candidates)}
       SELECT DISTINCT r.h AS height FROM reached r WHERE ${HELD(bits !== null)}
       ORDER BY r.h LIMIT ${limit - found.length}`,
      { ...bind, lo: String(lo), hi: String(last) }
    )) as { rows: Row[] }
    found.push(...rows.map((r) => toRowNumber(r.height as string)))
    if (cands.length < size) break
    lo = last + 1
  }
  return found
}

// The entries among `vsIds` that the selector selects at the block or whose credentials one it selects relies on
export async function issuerReached(
  db: Db,
  selector: Selector,
  height: number,
  vsIds: readonly string[]
): Promise<string[]> {
  if (vsIds.length === 0) return []
  const sel = selectionSql(selector, { ...DEPENDENT, h: 'CAST(:height AS int8)' }, { prev: true })
  if (sel.all || sel.reach === null) return [...vsIds]
  const wanted = new Set(vsIds)
  const r = await relianceOf(db, sel.reach, sel.bindings)
  const bind = reliance({ closure: r.closure, pairs: r.pairs.filter((p) => wanted.has(p[1])) })
  const { rows } = (await db.raw(
    `SELECT DISTINCT u.q FROM ${PAIRS} JOIN vid_history o ON o.vs_id = u.e JOIN blocks kb ON kb.height = CAST(:height AS int8)
     WHERE ${sel.where}`,
    { ...sel.bindings, ...bind, height: String(height) }
  )) as { rows: Row[] }
  return rows.map((x) => String(x.q))
}

export async function changedBlocks(
  db: Db,
  selector: Selector,
  bits: readonly string[],
  from: number,
  to: number,
  limit: number
): Promise<ChangedPage> {
  const sel = selectionSql(selector, AT, { prev: true })
  const base: Bindings = { ...sel.bindings, bits: pgArray(bits) }
  const found: number[] = []
  for (let lo = from; lo <= to && found.length <= limit; ) {
    const { rows: heights } = (await db.raw(
      `SELECT height FROM (${HEIGHTS(sel.reach)}) h GROUP BY height ORDER BY height LIMIT ${CHUNK}`,
      { ...base, lo: String(lo), hi: String(to) }
    )) as { rows: Row[] }
    if (heights.length === 0) break
    const last = toRowNumber(heights[heights.length - 1].height as string)
    if (sel.all) found.push(...heights.map((r) => toRowNumber(r.height as string)))
    else {
      const { rows } = (await db.raw(
        `SELECT DISTINCT k.height FROM (${CANDIDATES(sel.reach)}) k JOIN blocks kb ON kb.height = k.height
         WHERE ${sel.where} ORDER BY k.height LIMIT ${limit + 1 - found.length}`,
        { ...base, lo: String(lo), hi: String(last) }
      )) as { rows: Row[] }
      found.push(...rows.map((r) => toRowNumber(r.height as string)))
    }
    if (heights.length < CHUNK) break
    lo = last + 1
  }
  const page = found.slice(0, limit)
  return { blocks: await envelopesOf(db, sel, base, page), next: found.length > limit ? found[limit] : null }
}

// The rows of each block, in their order
function byBlock(rows: readonly Row[]): Map<number, Row[]> {
  const out = new Map<number, Row[]>()
  for (const r of rows) {
    const height = toRowNumber(r.height as string)
    const held = out.get(height)
    if (held) held.push(r)
    else out.set(height, [r])
  }
  return out
}

async function envelopesOf(
  db: Db,
  sel: SelectionSql,
  base: Bindings,
  heights: readonly number[]
): Promise<ChangedBlock[]> {
  if (heights.length === 0) return []
  const wanted = pgArray(heights)
  const { rows: picked } = (await db.raw(
    `SELECT DISTINCT k.height, k.vs_id, k.did, ${matchesAt(AT)} AS matches,
       (SELECT s.corporation_id FROM verifiable_service_v s
        WHERE s.entry_id = k.vs_id AND ${live('s', 'k.height')}) AS corporation_id
     FROM (${CANDIDATES(sel.reach)}) k JOIN blocks kb ON kb.height = k.height
     WHERE k.height = ANY(CAST(:wanted AS int8[])) AND (${sel.where})`,
    { ...base, lo: String(heights[0]), hi: String(heights[heights.length - 1]), wanted }
  )) as { rows: Row[] }
  const [pairRows, corpRows, times] = await Promise.all([
    db('resolver_envelope')
      .whereRaw('height = ANY(?::int8[])', [wanted])
      .select('height', 'vs_id', 'did', 'channels', 'triggers') as Promise<Row[]>,
    db('resolver_envelope_corp')
      .whereRaw('height = ANY(?::int8[])', [wanted])
      .orderBy('corporation_id')
      .select('height', 'corporation_id', 'channel', 'triggers') as Promise<Row[]>,
    db('blocks').whereRaw('height = ANY(?::int8[])', [wanted]).select('height', 'time_ns') as Promise<Row[]>,
  ])
  const key = (h: unknown, vs: unknown, did: unknown): string => `${h}|${vs}|${did}`
  const selected = new Map<number, { ref: PairRef; matches: boolean; corporationId: string | null }[]>()
  const chosen = new Set<string>()
  for (const r of picked) {
    const h = toRowNumber(r.height as string)
    const list = selected.get(h) ?? []
    list.push({
      ref: { vsId: String(r.vs_id), did: String(r.did) },
      matches: r.matches === true,
      corporationId: r.corporation_id === null ? null : String(r.corporation_id),
    })
    selected.set(h, list)
    chosen.add(key(h, r.vs_id, r.did))
  }
  const pairsAt = byBlock(pairRows)
  const corpsAt = byBlock(corpRows)
  const timeOf = new Map(times.map((r) => [toRowNumber(r.height as string), BigInt(r.time_ns as string)]))
  const out: ChangedBlock[] = []
  for (const height of heights) {
    const here = selected.get(height) ?? []
    const record: BlockRecord = {
      pairs: (pairsAt.get(height) ?? [])
        .filter((r) => chosen.has(key(height, r.vs_id, r.did)))
        .map((r) => ({
          did: String(r.did),
          vsId: String(r.vs_id),
          bits: json(r.channels) as PairEnvelope['bits'],
          triggers: json(r.triggers) as StoredTrigger[],
        })),
      corporations: (corpsAt.get(height) ?? []).map((r) => ({
        corporationId: String(r.corporation_id),
        bit: r.channel as 'corporation' | 'corporationDeposit',
        triggers: json(r.triggers) as StoredTrigger[],
      })),
    }
    const envelopes = await expandRecord(record, async (corporationId) =>
      here.filter((p) => p.matches && p.corporationId === corporationId).map((p) => p.ref)
    )
    out.push({ height, timeNs: timeOf.get(height) as bigint, envelopes })
  }
  return out
}
