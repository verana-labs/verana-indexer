import { VERIFIABLE_SERVICE } from '../../modules/vs/entities'
import { seenAt, vidRowsOf, vidRowsOfVid, viewOfRow } from '../../modules/vs/vid_history'
import { badRequest, defineRoute, notFound, param, parseUint64, responseTimeNs, stringParser } from '../framework'
import { rowFields, store } from './view'

export default defineRoute({
  path: '/v5/verifiable-service/identifier-history',
  response: 'IdentifierHistoryRow',
  params: [param('vid', stringParser(2048)), param('vs_id', parseUint64)],
  exclusive: [['vid', 'vs_id']],
  handler: async (ctx) => {
    const { vid, vs_id: vsId } = ctx.params
    if (vid === undefined && vsId === undefined) throw badRequest('one of vid and vs_id is required')
    const rows =
      vid !== undefined
        ? await vidRowsOfVid(ctx.db, vid, ctx.height)
        : await vidRowsOf(ctx.db, Number(vsId), ctx.height)
    if (rows.length === 0) throw notFound('no identifier history row matches')
    const at = await responseTimeNs(ctx)
    const owners = new Map<number, string>()
    for (const id of new Set(rows.map((r) => r.vsId))) {
      const version = await store.get(ctx.db, VERIFIABLE_SERVICE, id, ctx.height)
      if (!version) throw new Error(`entry ${id} of a vid_history row is not indexed`)
      owners.set(id, String(version.fields.corporation_id))
    }
    return {
      rows: rows.map((row) => {
        const view = viewOfRow(row, ctx.height, at)
        const { vid: text, ...rest } = rowFields(seenAt(row, ctx.height))
        return {
          vid: text,
          vs_id: String(row.vsId),
          corporation_id: owners.get(row.vsId),
          ...rest,
          current: view.current,
          window_open: view.windowOpen,
        }
      }),
    }
  },
})
