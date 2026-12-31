import { jsonSchemaOf } from '../../modules/cs/json_store'
import { defineRoute, notFound, RawBody } from '../framework'

// The stored string as it is: no envelope, no height in the body
export default defineRoute({
  path: '/v5/credential-schema/js/{id}',
  response: 'CredentialSchema',
  handler: async (ctx) => {
    const id = Number(ctx.params.id)
    const text = await jsonSchemaOf(ctx.db, id, ctx.height)
    if (text === null) throw notFound(`no credential schema ${id}`)
    return new RawBody(text, 'application/schema+json')
  },
})
