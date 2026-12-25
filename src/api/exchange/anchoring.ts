import { encodeInt64, encodeTimeNs } from '../../core/encode'
import type { Json } from '../../core/types'
import { atHeight, type RouteCtx } from '../framework'
import { fieldsOfRecord, type Row, vidRefsAt } from './view'

const enc = (v: unknown, encode: (x: never) => Json): Json =>
  v === null || v === undefined ? null : encode(v as never)
const id = (v: unknown): Json => enc(v, (x: string) => encodeInt64(String(x)))

// DigestAnchoring objects of exchange record rows (issuances that carried a digest), in the order given
export async function renderAnchorings(ctx: RouteCtx, rows: Row[]): Promise<Json[]> {
  const all = rows.map((r) => ({ row: r, f: fieldsOfRecord(r) }))
  const refs = await vidRefsAt(
    ctx.db,
    all.map(({ f }) => ({ vsId: Number(f.payer_vs_id), height: Number(f.height) }))
  )
  const schemas = [...new Set(all.map(({ f }) => String(f.schema_id)))]
  const anchoring = new Map<string, string>()
  if (schemas.length > 0) {
    const found = (await atHeight(ctx.db('credential_schema_v as c'), ctx.view, { alias: 'c', current: true })
      .whereIn('c.entry_id', schemas)
      .select('c.entry_id', 'c.credential_anchoring')) as Row[]
    for (const r of found) anchoring.set(String(r.entry_id), String(r.credential_anchoring))
  }
  return all.map(({ row, f }) => {
    const ref = refs.get(`${f.payer_vs_id}@${f.height}`)
    return {
      exchange_record_id: encodeInt64(String(row.entry_id)),
      exchange_id: (f.exchange_id as string | null) ?? null,
      tx_hash: f.tx_hash as string,
      height: id(f.height),
      time: enc(f.time, (x: bigint) => timeText(x)),
      msg_index: Number(f.msg_index),
      schema_id: id(f.schema_id),
      credential_anchoring: anchoring.get(String(f.schema_id)) ?? null,
      payer_vs_id: id(f.payer_vs_id),
      vid: ref?.vid ?? null,
      corporation_id: id(f.corporation_id),
      issuer_accreditation_id: id(f.issuer_accreditation_id),
      issuer_vs_id: id(f.issuer_vs_id),
      credential_valid_until: enc(f.credential_valid_until, (x: bigint) => timeText(x)),
      duplicate: f.duplicate as boolean | null,
      stored_digest: f.stored_digest as boolean,
      digest_entry_id: id(f.digest_entry_id),
    }
  })
}

const timeText = (ns: bigint): string => encodeTimeNs(BigInt(ns), 'seconds')
