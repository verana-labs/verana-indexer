import { CREDENTIAL_SCHEMA } from '../../modules/cs/entities'
import { defineRoute, notFound } from '../framework'
import { renderSchemas, store } from './view'

export default defineRoute({
  path: '/v5/credential-schema/get/{id}',
  response: 'CredentialSchema',
  handler: async (ctx) => {
    const id = Number(ctx.params.id)
    const version = await store.get(ctx.db, CREDENTIAL_SCHEMA, id, ctx.height)
    if (!version) throw notFound(`no credential schema ${id}`)
    const [schema] = await renderSchemas(ctx.db, [version], ctx.height, ctx.view.current)
    return { schema }
  },
})
