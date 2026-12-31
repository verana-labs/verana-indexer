import type { ApiState } from '../api/framework/state'
import { pegAtHeight } from '../api/trust-deposit/ledger'
import { blockTimeNs } from '../core/store/block_time'
import { type Db, toNs } from '../core/types'
import { storedNs } from '../modules/_values'
import type { ReadPoint } from '../modules/ac/derived'
import { ActionReads } from '../modules/ac/derived/u3_reads'
import { barredSql } from '../modules/td/barred'
import { decimalOf, scaledOf } from '../modules/td/decimal'
import { vidRowsOfVid, viewOfRow } from '../modules/vs/vid_history'
import { noCredentials } from './credential_trust'
import type {
  CredentialTrust,
  TrqpAccreditation,
  TrqpBlocks,
  TrqpDeposit,
  TrqpEcosystem,
  TrqpEntry,
  TrqpPoint,
  TrqpReader,
  TrqpReads,
  TrqpSchema,
} from './types'

type Row = Record<string, unknown>

const MAX_INT64 = BigInt('9223372036854775807')
const inRange = (id: string): boolean => /^[0-9]+$/.test(id) && BigInt(id) <= MAX_INT64

// Each step reads the first block at or above the middle height, so a gap is passed over
const LAST_AT_OR_BEFORE = `
  WITH RECURSIVE s(lo, hi, found, n) AS (
    SELECT ?::int8, ?::int8, NULL::int8, 0
    UNION ALL
    SELECT CASE WHEN b.height <= s.hi AND b.time_ns <= ?::numeric THEN b.height + 1 ELSE s.lo END,
           CASE WHEN b.height <= s.hi AND b.time_ns <= ?::numeric THEN s.hi ELSE (s.lo + s.hi) / 2 - 1 END,
           CASE WHEN b.height <= s.hi AND b.time_ns <= ?::numeric THEN b.height ELSE s.found END,
           s.n + 1
    FROM s LEFT JOIN LATERAL (
      SELECT height, time_ns FROM blocks WHERE height >= (s.lo + s.hi) / 2 ORDER BY height LIMIT 1
    ) b ON true
    WHERE s.lo <= s.hi)
  SELECT found FROM s ORDER BY n DESC LIMIT 1`

function blocksOf(db: Db, state: ApiState): TrqpBlocks {
  const first = state.segments[0]
  return {
    vprId: state.vprId ?? first.vprId ?? first.chainId,
    genesisTimeNs: first.genesisTimeNs,
    firstHeight: first.initialHeight,
    processedHeight: state.processedHeight,
    // a height no block has (a gap, or a head ahead of the blocks read) takes the time of the last block before it
    async timeOf(height) {
      if (height === state.processedHeight && state.processedTimeNs !== null) return state.processedTimeNs
      const t = await blockTimeNs(db, height)
      if (t !== null) return t
      const before = (await db('blocks')
        .where('height', '<', String(height))
        .orderBy('height', 'desc')
        .first('time_ns')) as { time_ns: string } | undefined
      return before ? toNs(before.time_ns) : (state.processedTimeNs ?? first.genesisTimeNs)
    },
    // the last block at or before tNs in one binary search: heights have gaps only between segments and times never fall
    async atOrBefore(tNs) {
      if (state.processedTimeNs !== null && tNs >= state.processedTimeNs) return state.processedHeight
      const t = tNs.toString()
      const { rows } = (await db.raw(LAST_AT_OR_BEFORE, [first.initialHeight, state.processedHeight, t, t, t])) as {
        rows: { found: string | null }[]
      }
      const found = rows[0]?.found
      return found === null || found === undefined ? null : Number(found)
    },
  }
}

class DbReads implements TrqpReads {
  private readonly actions: ActionReads

  constructor(
    private readonly db: Db,
    private readonly point: ReadPoint
  ) {
    this.actions = new ActionReads(db, point)
  }

  private live(alias: string): string {
    const h = this.point.height
    return `${alias}.valid_from <= ${h} AND (${alias}.valid_to IS NULL OR ${alias}.valid_to > ${h})`
  }

  async entry(vsId: string): Promise<TrqpEntry | null> {
    if (!inRange(vsId)) return null
    const owner = (await this.actions.owners([Number(vsId)])).get(Number(vsId))
    return owner === undefined ? null : { id: vsId, corporationId: String(owner) }
  }

  async entryOfDid(did: string): Promise<TrqpEntry | null> {
    const rows = await vidRowsOfVid(this.db, did, this.point.height)
    const current = rows.find((r) => viewOfRow(r, this.point.height, this.point.timeNs).current)
    return current ? this.entry(String(current.vsId)) : null
  }

  async schema(id: string): Promise<TrqpSchema | null> {
    if (!inRange(id)) return null
    const { rows } = (await this.db.raw(
      `SELECT s.entry_id, s.ecosystem_id, s.archived, s.issuer_onboarding_mode, s.verifier_onboarding_mode,
              s.verifier_credential_schema_ids
       FROM credential_schema_v s WHERE s.entry_id = ?::int8 AND ${this.live('s')}`,
      [id]
    )) as { rows: Row[] }
    const r = rows[0]
    if (!r) return null
    return {
      id: String(r.entry_id),
      ecosystemId: String(r.ecosystem_id),
      archived: r.archived === true,
      issuerMode: String(r.issuer_onboarding_mode),
      verifierMode: String(r.verifier_onboarding_mode),
      verifierCredentialSchemaIds: ((r.verifier_credential_schema_ids as unknown[] | null) ?? []).map(String),
    }
  }

  async ecosystem(id: string): Promise<TrqpEcosystem | null> {
    if (!inRange(id)) return null
    const { rows } = (await this.db.raw(
      `SELECT e.entry_id, e.vs_id, e.created, e.archived, e.active_version
       FROM ecosystem_v e WHERE e.entry_id = ?::int8 AND ${this.live('e')}`,
      [id]
    )) as { rows: Row[] }
    const r = rows[0]
    if (!r) return null
    const since = (await this.db('ecosystem_vs_history')
      .where('ecosystem_id', id)
      .where('from_height', '<=', String(this.point.height))
      .where((b) => b.whereNull('until_height').orWhere('until_height', '>', String(this.point.height)))
      .orderBy('from_height', 'desc')
      .first('from_at')) as Row | undefined
    return {
      id: String(r.entry_id),
      vsId: String(r.vs_id),
      created: toNs(r.created as string),
      archived: r.archived === true,
      activeVersion: Number(r.active_version),
      identifierSince: since ? toNs(since.from_at as string) : null,
    }
  }

  async accreditations(vsId: string, schemaId: string, role: string): Promise<TrqpAccreditation[]> {
    if (!inRange(vsId) || !inRange(schemaId)) return []
    const { rows } = (await this.db.raw(
      `SELECT a.entry_id, a.effective_from, a.effective_until, a.deleted
       FROM accreditation_v a
       WHERE a.vs_id = ?::int8 AND a.schema_id = ?::int8 AND a.role = ? AND ${this.live('a')}
       ORDER BY a.entry_id`,
      [vsId, schemaId, role]
    )) as { rows: Row[] }
    const flags = await this.actions.state.flagsOf(rows.map((r) => Number(r.entry_id)))
    const out: TrqpAccreditation[] = []
    for (const r of rows) {
      const f = flags.get(Number(r.entry_id))
      if (f)
        out.push({
          id: String(r.entry_id),
          state: f.accreditation_state,
          effectiveFrom: storedNs(r.effective_from),
          effectiveUntil: storedNs(r.effective_until),
          excludedAbove: f.excluded_above,
          deleted: r.deleted === true,
        })
    }
    return out
  }

  async deposit(vsId: string, schemaId: string, role: string): Promise<TrqpDeposit | null> {
    if (!inRange(vsId) || !inRange(schemaId)) return null
    const { rows } = (await this.db.raw(
      `SELECT p.tu, ${barredSql('p')} AS barred FROM participation_trust_deposit_v p
       WHERE p.vs_id = ?::int8 AND p.schema_id = ?::int8 AND p.role = ? AND NOT p.deleted AND ${this.live('p')}`,
      [vsId, schemaId, role]
    )) as { rows: Row[] }
    const r = rows[0]
    return r ? { tu: decimalOf(scaledOf(r.tu)), barred: r.barred === true } : null
  }

  async corporationBarred(corporationId: string): Promise<boolean> {
    if (!inRange(corporationId)) return false
    return (await this.actions.trustDeposits([Number(corporationId)])).get(Number(corporationId))?.barred === true
  }

  async ecosystemBarred(ecosystemId: string, corporationId: string): Promise<boolean> {
    const pair = { ecosystemId: Number(ecosystemId), corporationId: Number(corporationId) }
    return (await this.actions.barred([pair])).size > 0
  }

  async gfAccepted(ecosystemId: string, corporationId: string): Promise<boolean> {
    const e = Number(ecosystemId)
    const c = Number(corporationId)
    const parties = await this.actions.partiesOf([{ ecosystemId: e, controller: null, corporationIds: [c] }])
    return parties.get(e)?.get(c)?.gfOk === true
  }

  peg(): Promise<string> {
    return pegAtHeight(this.db, this.point.height)
  }
}

// TRQP over the indexed tables: the state of the response block, judged at its time. `state` is the api state of the
// request (segments and processed height).
export function dbReader(db: Db, state: ApiState, credentials: CredentialTrust = noCredentials): TrqpReader {
  return {
    blocks: blocksOf(db, state),
    at: (point: TrqpPoint) => new DbReads(db, point),
    credentials,
  }
}
