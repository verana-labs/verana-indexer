import { defineRoute, notFound, param, parseDigest } from '../framework'
import { entryOf, renderDigests, rowsOfDigest } from './view'

export const getDigest = defineRoute({
  path: '/v5/digest/get',
  response: 'Digest',
  params: [param('digest', parseDigest, { required: true })],
  handler: async (ctx) => {
    const entry = entryOf(await rowsOfDigest(ctx, ctx.params.digest.text))
    if (entry === null) throw notFound('no entry of this digest at this block')
    return { digest: (await renderDigests(ctx, [entry]))[0] }
  },
})
