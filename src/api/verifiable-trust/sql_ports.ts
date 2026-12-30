// The ports of the stream and the lists over the database
import { pgArray } from '../../core/pg_array'
import { blockTimeNs } from '../../core/store/block_time'
import type { Db } from '../../core/types'
import { toRowNumber } from '../../core/types'
import { openState } from '../../resolver/state'
import { inForce, type StatePoint } from '../../resolver/state/loader'
import { readBlockPairs, sqlView } from '../../resolver/stream'
import { versionStartsAt } from '../../resolver/whitelist'
import { readApiState } from '../framework/state'
import { changedBlocks, issuerHeights, issuerReached } from './changes_sql'
import { didRows } from './dids_sql'
import { live, presentsAmong, presentsLateral } from './selection_sql'
import type { SelectionReads, VtPorts, VtView } from './types'

type Row = Record<string, unknown>

// Entries read before the index of presenters is used, at least; pages above PROBE_LIMIT go to the index
const PROBE_FLOOR = 256
const PROBE_LIMIT = 2048

const byId = (a: string, b: string): number => (BigInt(a) < BigInt(b) ? -1 : BigInt(a) > BigInt(b) ? 1 : 0)

export class SqlSelectionReads implements SelectionReads {
  constructor(
    private readonly db: Db,
    private readonly point: StatePoint
  ) {}

  private live(alias: string): string {
    const h = Number(this.point.height)
    return this.point.head
      ? `${alias}.valid_to IS NULL`
      : `${alias}.valid_from <= ${h} AND (${alias}.valid_to IS NULL OR ${alias}.valid_to > ${h})`
  }

  async entriesOfAccounts(accounts: string[]): Promise<string[]> {
    if (accounts.length === 0) return []
    const rows = (await inForce(this.db('verifiable_service_v'), this.point)
      .whereRaw('vs_account = ANY(?)', [accounts])
      .select('entry_id')) as Row[]
    return rows.map((r) => String(r.entry_id)).sort(byId)
  }

  async childEntries(vsIds: string[]): Promise<string[]> {
    if (vsIds.length === 0) return []
    const { rows } = (await this.db.raw(
      `SELECT DISTINCT c.vs_id FROM accreditation_v c
       JOIN accreditation_v v ON v.entry_id = c.validator_accreditation_id
       WHERE ${this.live('c')} AND ${this.live('v')} AND NOT c.deleted AND NOT v.deleted
         AND v.vs_id = ANY(?::int8[])`,
      [pgArray(vsIds)]
    )) as { rows: Row[] }
    return rows.map((r) => String(r.vs_id)).sort(byId)
  }

  async presentingEntries(schemaIds: readonly string[], after: string | null = null, limit = 1_000_000) {
    if (schemaIds.length === 0) return []
    const h = 'CAST(:height AS int8)'
    const size = Math.max(1, Math.floor(limit))
    const t = 'CAST(:time AS int8)'
    const bindings = {
      height: String(this.point.height),
      time: String(this.point.timeNs),
      after,
      schemas: pgArray(schemaIds),
    }
    const entries = (rows: Row[]) => rows.map((r) => ({ vsId: String(r.entry_id), did: String(r.vid) }))
    // the first entries after the cursor, each tested for presenting: when they fill the page, or are all there are,
    // that is the page
    const window = Math.max(PROBE_FLOOR, size * 3)
    if (size <= PROBE_LIMIT) {
      const { rows } = (await this.db.raw(
        `WITH w AS MATERIALIZED (
           SELECT s.entry_id, s.vid FROM verifiable_service_v s
           WHERE ${live('s', h)} AND (CAST(:after AS int8) IS NULL OR s.entry_id > CAST(:after AS int8))
           ORDER BY s.entry_id LIMIT ${window})
         SELECT w.entry_id, w.vid, (SELECT count(*) FROM w) AS n FROM w
         CROSS JOIN LATERAL ${presentsLateral('w.vid', h, t)} x
         ORDER BY w.entry_id LIMIT ${size}`,
        bindings
      )) as { rows: Row[] }
      const read = Number(rows[0]?.n ?? 0)
      if (rows.length >= size || (rows.length > 0 && read < window)) return entries(rows)
      if (rows.length === 0 && (await this.exhausted(bindings, window))) return []
    }
    const { rows } = await this.db.raw(
      `SELECT s.entry_id, s.vid FROM verifiable_service_v s
       WHERE ${live('s', h)} AND (CAST(:after AS int8) IS NULL OR s.entry_id > CAST(:after AS int8))
         AND ${presentsAmong('s.vid', h, t)}
       ORDER BY s.entry_id LIMIT ${size}`,
      bindings
    )
    return entries(rows as Row[])
  }

  // fewer than `window` entries follow the cursor
  private async exhausted(bindings: { height: string; after: string | null }, window: number): Promise<boolean> {
    const { rows } = (await this.db.raw(
      `SELECT count(*) AS n FROM (
         SELECT 1 FROM verifiable_service_v s
         WHERE ${live('s', 'CAST(:height AS int8)')} AND (CAST(:after AS int8) IS NULL OR s.entry_id > CAST(:after AS int8))
         LIMIT ${window}) w`,
      { height: bindings.height, after: bindings.after }
    )) as { rows: Row[] }
    return Number(rows[0].n) < window
  }

  async schemasByDigest(sri: string): Promise<string[]> {
    const rows = (await inForce(this.db('credential_schema_v'), this.point)
      .where('json_schema_digest_sri', sri)
      .select('entry_id')) as Row[]
    return rows.map((r) => String(r.entry_id)).sort(byId)
  }
}

export function sqlPorts(db: Db): VtPorts {
  return {
    async head() {
      const s = await readApiState(db)
      if (s.processedTimeNs === null) throw new Error('no block is processed')
      return { height: s.processedHeight, timeNs: s.processedTimeNs }
    },
    async viewAt(height): Promise<VtView> {
      const { point, context } = await openState(db, height, { beyondProcessed: true })
      return { ...sqlView(db, point, context), sel: new SqlSelectionReads(db, point) }
    },
    envelopesAt: (height) => readBlockPairs(db, height),
    async heightsWithEnvelopes(from, to, limit, bits, within) {
      if (within) {
        const narrowed = await issuerHeights(db, within, bits ?? null, from, to, limit)
        if (narrowed) return narrowed
      }
      const pairBits = bits ? 'AND jsonb_exists_any(channels, ?::text[])' : ''
      const corpBits = bits ? 'AND channel = ANY(?::text[])' : ''
      const args = [String(from), String(to), ...(bits ? [[...bits]] : [])]
      const { rows } = (await db.raw(
        `SELECT height FROM (
           SELECT height FROM resolver_envelope WHERE height BETWEEN ?::int8 AND ?::int8 ${pairBits}
           UNION
           SELECT height FROM resolver_envelope_corp WHERE height BETWEEN ?::int8 AND ?::int8 ${corpBits}
         ) h ORDER BY height LIMIT ?`,
        [...args, ...args, limit]
      )) as { rows: Row[] }
      return rows.map((r) => toRowNumber(r.height as string))
    },
    issuerReach: (selector, height, vsIds) => issuerReached(db, selector, height, vsIds),
    indexedDids: (height, selector, match, after, limit) => didRows(db, height, selector, match, after, limit),
    changedBlocks: (selector, bits, from, to, limit) => changedBlocks(db, selector, bits, from, to, limit),
    async nextHeight(height) {
      const row = (await db('blocks').where('height', '>', String(height)).min('height as next').first()) as
        | { next: string | null }
        | undefined
      return row?.next == null ? null : toRowNumber(row.next)
    },
    async ecsFromHeights(heights) {
      const starts = await versionStartsAt(db, heights)
      const first = starts.includes(null) ? (await readApiState(db)).segments[0].initialHeight : 0
      return starts.map((h) => h ?? first)
    },
    async timeOf(height) {
      const t = await blockTimeNs(db, height)
      if (t === null) throw new RangeError(`block ${height} is not indexed`)
      return t
    },
  }
}
