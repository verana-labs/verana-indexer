import { DIGEST_SOURCES } from '../../modules/di/entities'
import {
  applyIdPage,
  atHeight,
  defineRoute,
  enumParser,
  param,
  parseBoolean,
  parseTimestamp,
  parseUint64,
} from '../framework'
import { whereTimeBefore, whereTimeFrom } from '../framework/modified'
import { renderDigests, versionOfRow } from './view'

export const listDigests = defineRoute({
  path: '/v5/digest/list',
  response: 'Digest',
  pagination: 'id',
  params: [
    param('vs_id', parseUint64),
    param('corporation_id', parseUint64),
    param('schema_id', parseUint64),
    param('notarization', parseBoolean),
    param('ecosystem_id', parseUint64),
    param('source', enumParser(DIGEST_SOURCES)),
    param('revoked', parseBoolean),
    param('include_deleted', parseBoolean),
    param('min_created', parseTimestamp),
    param('max_created', parseTimestamp),
  ],
  handler: async (ctx) => {
    if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
    const p = ctx.params
    const q = atHeight(ctx.db('digest_v as d'), ctx.view, { alias: 'd', current: true }).select('d.*')
    if (p.vs_id !== undefined) q.where('d.vs_id', p.vs_id.toString())
    if (p.corporation_id !== undefined) {
      q.whereIn(
        'd.vs_id',
        atHeight(ctx.db('verifiable_service_v as s'), ctx.view, { alias: 's', current: true })
          .where('s.corporation_id', p.corporation_id.toString())
          .select('s.entry_id')
      )
    }
    if (p.schema_id !== undefined) q.where('d.schema_id', p.schema_id.toString())
    if (p.notarization !== undefined) q.whereRaw(`d.schema_id IS ${p.notarization ? '' : 'NOT '}NULL`)
    if (p.ecosystem_id !== undefined) {
      q.whereIn(
        'd.schema_id',
        atHeight(ctx.db('credential_schema_v as c'), ctx.view, { alias: 'c', current: true })
          .where('c.ecosystem_id', p.ecosystem_id.toString())
          .select('c.entry_id')
      )
    }
    if (p.source !== undefined) q.where('d.source', p.source)
    if (p.revoked !== undefined) q.whereRaw(`d.revoked IS ${p.revoked ? 'NOT ' : ''}NULL`)
    if (p.include_deleted !== true) q.where('d.deleted', false)
    if (p.min_created !== undefined) whereTimeFrom(q, 'd.created', p.min_created)
    if (p.max_created !== undefined) whereTimeBefore(q, 'd.created', p.max_created)
    const rows = (await applyIdPage(q, ctx.page, 'd.entry_id')) as Record<string, unknown>[]
    return { digests: await renderDigests(ctx, rows.map(versionOfRow)) }
  },
})
