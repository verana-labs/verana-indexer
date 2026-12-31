import { encodeInt64, encodeTimeNs } from '../../core/encode'
import { columnOf, itemFields, persistedFields } from '../../core/store/entity_table'
import { fromDb } from '../../core/store/values'
import { type Db, type Fields, type Json, toRowNumber } from '../../core/types'
import { EXCHANGE_RECORD } from '../../modules/ex/entities'
import { renderSponsorFailure } from '../delegation/sponsor_failures'
import { atHeight, type Body, type RouteCtx } from '../framework'

export type Row = Record<string, unknown>

const FIELDS = itemFields(EXCHANGE_RECORD)

// The stored fields of a row of the version table
export function fieldsOfRecord(row: Row): Fields {
  const fields: Fields = {}
  for (const f of persistedFields(EXCHANGE_RECORD)) fields[f.name] = fromDb(f.sql, row[columnOf(f)])
  return fields
}

const encoded = (fields: Fields, name: string): Json => {
  const value = fields[name]
  return value === null || value === undefined ? null : (FIELDS.get(name)?.encode(value) ?? null)
}

export interface VidRef {
  vs_id: string
  vid: string
  corporation_id: string
}

// The identifier each entry held at the block of each reference, and its owner
export async function vidRefsAt(db: Db, pairs: { vsId: number; height: number }[]): Promise<Map<string, VidRef>> {
  const out = new Map<string, VidRef>()
  const wanted = [...new Map(pairs.map((p) => [`${p.vsId}@${p.height}`, p])).values()]
  if (wanted.length === 0) return out
  const values = wanted.map(() => '(?::int8, ?::int8)').join(', ')
  const { rows } = (await db.raw(
    `SELECT x.vs, x.h, s.vid, s.corporation_id FROM (VALUES ${values}) AS x(vs, h)
     JOIN verifiable_service_v s ON s.entry_id = x.vs AND s.valid_from <= x.h AND (s.valid_to IS NULL OR s.valid_to > x.h)`,
    wanted.flatMap((p) => [String(p.vsId), String(p.height)])
  )) as { rows: Row[] }
  for (const r of rows) {
    out.set(`${r.vs}@${r.h}`, {
      vs_id: encodeInt64(String(r.vs)),
      vid: String(r.vid),
      corporation_id: encodeInt64(String(r.corporation_id)),
    })
  }
  return out
}

// `revoked` of each Digest row at the response block
async function revokedOf(ctx: RouteCtx, ids: number[]): Promise<Map<number, string>> {
  const out = new Map<number, string>()
  if (ids.length === 0) return out
  const rows = (await atHeight(ctx.db('digest_v as d'), ctx.view, { alias: 'd', current: true })
    .whereIn('d.entry_id', ids.map(String))
    .whereNotNull('d.revoked')
    .select('d.entry_id', 'd.revoked')) as Row[]
  for (const r of rows) out.set(toRowNumber(r.entry_id as string), encodeTimeNs(BigInt(r.revoked as string), 'seconds'))
  return out
}

// The SponsorFailure rows the settlements name
async function failuresOf(ctx: RouteCtx, ids: number[]): Promise<Map<number, Json>> {
  const out = new Map<number, Json>()
  if (ids.length === 0) return out
  const rows = (await atHeight(ctx.db('sponsor_failure_v as v'), ctx.view, { alias: 'v', current: true })
    .whereIn('v.entry_id', ids.map(String))
    .select('v.*')) as Row[]
  for (const r of rows) out.set(toRowNumber(r.entry_id as string), renderSponsorFailure(r))
  return out
}

interface Stored {
  funder: string | null
  funder_corporation_id: string | null
  transfers: Json[]
  mints: Json[]
  sponsor_failure_id?: number | null
}

// ExchangeRecord objects of rows of the version table, the settlement only on request
export async function renderRecords(ctx: RouteCtx, rows: Row[], settlement: boolean): Promise<Body[]> {
  const all = rows.map(fieldsOfRecord)
  const refs = await vidRefsAt(
    ctx.db,
    all.flatMap((f) =>
      [f.issuer_entry_id, f.verifier_entry_id, f.vua_issuer_entry_id]
        .filter((v) => v !== null && v !== undefined)
        .map((v) => ({ vsId: Number(v), height: Number(f.height) }))
    )
  )
  const revoked = await revokedOf(
    ctx,
    all.filter((f) => f.digest_entry_id !== null).map((f) => Number(f.digest_entry_id))
  )
  const failures = settlement
    ? await failuresOf(
        ctx,
        all.flatMap((f) => {
          const id = (f.settlement as Stored | null)?.sponsor_failure_id
          return id === null || id === undefined ? [] : [id]
        })
      )
    : new Map<number, Json>()
  const refOf = (entry: unknown, height: unknown): VidRef | null =>
    entry === null || entry === undefined ? null : (refs.get(`${entry}@${height}`) ?? null)

  return all.map((f, i) => {
    const body: Body = {
      id: encodeInt64(String(rows[i].entry_id)),
      kind: encoded(f, 'kind'),
      exchange_id: encoded(f, 'exchange_id'),
      tx_hash: encoded(f, 'tx_hash'),
      height: encoded(f, 'height'),
      time: encoded(f, 'time'),
      msg_index: encoded(f, 'msg_index'),
      schema_id: encoded(f, 'schema_id'),
      ecosystem_id: encoded(f, 'ecosystem_id'),
      issuer_accreditation_id: encoded(f, 'issuer_accreditation_id'),
      issuer_vs_id: encoded(f, 'issuer_vs_id'),
      verifier_accreditation_id: encoded(f, 'verifier_accreditation_id'),
      verifier_vs_id: encoded(f, 'verifier_vs_id'),
      vua_issuer_accreditation_id: encoded(f, 'vua_issuer_accreditation_id'),
      credential_digest: encoded(f, 'credential_digest'),
      credential_valid_until: encoded(f, 'credential_valid_until'),
      presentation_digest: encoded(f, 'presentation_digest'),
      presentation_valid_until: encoded(f, 'presentation_valid_until'),
      payer_vs_id: encoded(f, 'payer_vs_id'),
      corporation_id: encoded(f, 'corporation_id'),
      signer: encoded(f, 'signer'),
      issuer: refOf(f.issuer_entry_id, f.height),
      verifier: refOf(f.verifier_entry_id, f.height),
      vua_issuer: refOf(f.vua_issuer_entry_id, f.height),
      stored_digest: encoded(f, 'stored_digest'),
      duplicate: encoded(f, 'duplicate'),
      digest_entry_id: encoded(f, 'digest_entry_id'),
      digest_revoked:
        f.digest_entry_id === null || f.digest_entry_id === undefined
          ? null
          : (revoked.get(Number(f.digest_entry_id)) ?? null),
    }
    if (settlement) {
      const s = (f.settlement ?? { funder: null, funder_corporation_id: null, transfers: [], mints: [] }) as Stored
      body.settlement = {
        funder: s.funder,
        funder_corporation_id: s.funder_corporation_id,
        transfers: s.transfers,
        mints: s.mints,
        sponsor_failure:
          s.sponsor_failure_id === null || s.sponsor_failure_id === undefined
            ? null
            : (failures.get(s.sponsor_failure_id) ?? null),
      }
    }
    return body
  })
}
