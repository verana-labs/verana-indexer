import { MsgType } from '../../gen/verana/de/v1/msg_type'
import { VID_HISTORY } from '../../modules/vs/vid_history'
import {
  accountParser,
  applyIdPage,
  atHeight,
  defineRoute,
  enumParser,
  param,
  parseBoolean,
  parseTimestamp,
  parseUint64,
  responseTimeNs,
  stringParser,
  whereModifiedAfter,
} from '../framework'
import { accredited, ecosystemEntry, entriesUnderEcosystem, entriesUnderSchema } from '../participants/live'
import { enrich, filterParams, trustParams, trustRequestOf, trustRequires, whereTrust } from '../trust'
import { renderServices, versionOfRow } from './view'

const MSG_TYPES = Object.keys(MsgType).filter((n) => n.startsWith('MSG_TYPE_') && n !== 'MSG_TYPE_UNSPECIFIED')

// `%`, `_` and the escape itself are literal in a LIKE pattern
const likePrefix = (text: string): string => `${text.replace(/[!%_]/g, (c) => `!${c}`)}%`

export default defineRoute({
  path: '/v5/verifiable-service/list',
  response: 'VerifiableService',
  pagination: 'id',
  params: [
    param('corporation_id', parseUint64),
    param('vs_account', accountParser()),
    param('vid', stringParser(2048)),
    param('include_former', parseBoolean),
    param('vid_prefix', stringParser(2048)),
    param('msg_type', enumParser(MSG_TYPES)),
    param('schema_id', parseUint64),
    param('ecosystem_id', parseUint64),
    param('has_accreditations', parseBoolean),
    param('modified_after', parseTimestamp),
    ...filterParams,
    ...trustParams,
  ],
  requires: { include_former: ['vid'], ...trustRequires },
  handler: async (ctx) => {
    if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
    const p = ctx.params
    const trust = trustRequestOf(p)
    const q = atHeight(ctx.db('verifiable_service_v as v'), ctx.view, { alias: 'v', current: true }).select('v.*')
    if (p.corporation_id !== undefined) q.where('v.corporation_id', p.corporation_id.toString())
    if (p.vs_account !== undefined) q.where('v.vs_account', p.vs_account.text)
    if (p.vid !== undefined) {
      if (p.include_former === true) {
        const at = await responseTimeNs(ctx)
        q.where((b) =>
          b
            .where('v.vid', p.vid)
            .orWhereIn(
              'v.entry_id',
              ctx
                .db(VID_HISTORY)
                .select('vs_id')
                .where('vid', p.vid)
                .where('acquired_height', '<=', String(ctx.height))
                .where('replaced_height', '<=', String(ctx.height))
                .where('transition_until', '>', at.toString())
            )
        )
      } else {
        q.where('v.vid', p.vid)
      }
    }
    if (p.vid_prefix !== undefined) q.whereRaw("v.vid LIKE ? ESCAPE '!'", [likePrefix(p.vid_prefix)])
    if (p.msg_type !== undefined) q.whereRaw('v.msg_types @> ARRAY[?]::text[]', [p.msg_type])
    if (p.schema_id !== undefined) {
      const under = entriesUnderSchema(ctx.view, p.schema_id)
      q.whereRaw(`v.entry_id IN (${under.text})`, under.bindings)
    }
    if (p.ecosystem_id !== undefined) {
      const under = entriesUnderEcosystem(ctx.view, p.ecosystem_id)
      const own = ecosystemEntry(ctx.view, p.ecosystem_id)
      q.where((b) =>
        b
          .whereRaw(`v.entry_id IN (${under.text})`, under.bindings)
          .orWhereRaw(`v.entry_id IN (${own.text})`, own.bindings)
      )
    }
    if (p.has_accreditations !== undefined) {
      const held = accredited(ctx.view, 'v.entry_id')
      q.whereRaw(`${p.has_accreditations ? '' : 'NOT '}${held.text}`, held.bindings)
    }
    if (p.modified_after !== undefined) whereModifiedAfter(q, 'v.modified', p.modified_after)
    await whereTrust(ctx, q, 'v.entry_id', { trusted: p.trusted, q: p.q })
    const rows = (await applyIdPage(q, ctx.page, 'v.entry_id')) as Record<string, unknown>[]
    const bodies = await renderServices(ctx, rows.map(versionOfRow))
    await enrich(
      ctx,
      bodies.map((body) => ({ body, vsId: String(body.id) })),
      { names: true, trust }
    )
    return { verifiable_services: bodies }
  },
})
