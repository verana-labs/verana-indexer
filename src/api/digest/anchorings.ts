import { renderAnchorings } from '../exchange/anchoring'
import { applyIdPage, atHeight, type Body, defineRoute, param, parseDigest, parseUint64 } from '../framework'
import { entryOf, renderDigests, rowsOfDigest } from './view'

type Row = Record<string, unknown>

export const listAnchorings = defineRoute({
  path: '/v5/digest/anchorings',
  response: 'ListDigestAnchoringsResponse',
  pagination: 'id',
  page: { order: 'asc' },
  params: [
    param('digest', parseDigest, { required: true }),
    param('vs_id', parseUint64),
    param('schema_id', parseUint64),
  ],
  handler: async (ctx): Promise<Body> => {
    if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
    const p = ctx.params
    const text = p.digest.text as string
    const versions = await rowsOfDigest(ctx, text)
    const entry = entryOf(versions)
    const q = atHeight(ctx.db('exchange_record_v as e'), ctx.view, { alias: 'e', current: true })
      .where('e.kind', 'ISSUANCE')
      .where('e.credential_digest', text)
      .select('e.*')
    if (p.vs_id !== undefined) q.where('e.payer_vs_id', p.vs_id.toString())
    if (p.schema_id !== undefined) q.where('e.schema_id', p.schema_id.toString())
    const rows = (await applyIdPage(q, ctx.page, 'e.entry_id')) as Row[]
    const anchorings = await renderAnchorings(ctx, rows)
    const rendered = await renderDigests(ctx, versions)
    const current = entry === null ? null : (rendered[versions.indexOf(entry)] ?? null)
    return { digest: text, digest_entry: current, digest_entries: rendered, anchorings }
  },
})
