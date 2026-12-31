import { Buffer } from 'node:buffer'
import { applyIdPage, type Body, notFound, ParseError, type Parser, type RouteCtx, upToHeight } from '../framework'
import { whereTimeBefore, whereTimeFrom } from '../framework/modified'
import { enrich, trustRequestOf } from '../trust'
import { type Row, renderRecords } from './view'

const BASE64 = /^[A-Za-z0-9+/]+={0,2}$/
const HEX64 = /^[0-9a-fA-F]{64}$/

// Standard base64 with padding, canonical, of any length
export const parseBase64: Parser<string> = (raw) => {
  if (!BASE64.test(raw) || raw.length % 4 !== 0 || Buffer.from(raw, 'base64').toString('base64') !== raw)
    throw new ParseError('must be standard base64 with padding')
  return raw
}

// Transaction hash, hex, any case
export const parseTxHash: Parser<string> = (raw) => {
  if (!HEX64.test(raw)) throw new ParseError('must be 64 hex characters')
  return raw.toUpperCase()
}

// Any text is an exchange id: the chain enforces its form and a lookup that finds none is a 404
export const parseExchangeId: Parser<string> = (raw) => {
  if (raw.length === 0 || raw.length > 256 || /\p{Cc}/u.test(raw)) throw new ParseError('is not an exchange id')
  return raw
}

const records = (ctx: RouteCtx) => upToHeight(ctx.db('exchange_record_v as r'), 'r.valid_from', ctx.view)

// EX-QRY-1: every record of the exchange id, oldest first
export async function getRecords(ctx: RouteCtx): Promise<Body> {
  const id = String(ctx.params.exchange_id).toLowerCase()
  const rows = (await records(ctx)
    .whereRaw('lower(r.exchange_id) = ?', [id])
    .orderBy('r.entry_id')
    .select('r.*')) as Row[]
  if (rows.length === 0) throw notFound('no exchange record carries that exchange id')
  return { exchange_records: await renderRecords(ctx, rows, ctx.params.settlement === true) }
}

const byEntry: Record<string, string> = { issuer_vs_id: 'issuer_entry_id', verifier_vs_id: 'verifier_entry_id' }

// EX-QRY-2: records at the response block, filters joined by AND
export async function listRecords(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const p = ctx.params
  const trust = trustRequestOf(p)
  const distinct = p.distinct as 'issuer_vs_id' | 'verifier_vs_id' | undefined
  const q = records(ctx)
  if (p.kind !== undefined) q.where('r.kind', p.kind)
  if (p.tx_hash !== undefined) q.where('r.tx_hash', p.tx_hash)
  for (const name of [
    'schema_id',
    'ecosystem_id',
    'issuer_accreditation_id',
    'verifier_accreditation_id',
    'vua_issuer_accreditation_id',
    'payer_vs_id',
    'corporation_id',
  ])
    if (p[name] !== undefined) q.where(`r.${name}`, p[name].toString())
  for (const [name, column] of Object.entries(byEntry))
    if (p[name] !== undefined) q.where(`r.${column}`, p[name].toString())
  if (p.vs_id !== undefined) q.whereRaw('r.party_vs_ids @> ARRAY[?]::int8[]', [p.vs_id.toString()])
  if (p.party_corporation_id !== undefined)
    q.whereRaw('r.party_corporation_ids @> ARRAY[?]::int8[]', [p.party_corporation_id.toString()])
  if (p.credential_digest !== undefined) q.where('r.credential_digest', p.credential_digest)
  if (p.presentation_digest !== undefined) q.where('r.presentation_digest', p.presentation_digest)
  if (p.min_time !== undefined) whereTimeFrom(q, 'r.time_ns', p.min_time as bigint)
  if (p.max_time !== undefined) whereTimeBefore(q, 'r.time_ns', p.max_time as bigint)
  if (distinct !== undefined) {
    // the latest record of each issuer or verifier entry among the rows the other filters keep
    const column = `r.${byEntry[distinct]}`
    const latest = q.clone().whereNotNull(column).groupBy(column).select(ctx.db.raw('max(r.entry_id)'))
    q.whereIn('r.entry_id', latest)
  }
  const rows = (await applyIdPage(q, ctx.page, 'r.entry_id').select('r.*')) as Row[]
  const listed = await renderRecords(ctx, rows, ctx.params.settlement === true)
  const refs = listed.flatMap((r) =>
    ['issuer', 'verifier', 'vua_issuer'].flatMap((name) => {
      const ref = r[name] as Body | null
      return ref ? [{ body: ref, vsId: String(ref.vs_id) }] : []
    })
  )
  await enrich(ctx, refs, { names: false, trust })
  return { exchange_records: listed }
}
