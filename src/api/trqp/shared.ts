import { parseBody, TrqpBadRequest, type TrqpReader } from '../../trqp'
import { resolverCredentials } from '../../trqp/credential_trust'
import { dbReader } from '../../trqp/db_reader'
import type { TrqpResponse } from '../../trqp/response'
import type { RouteCtx } from '../framework'
import { badRequest } from '../framework'

export const readerOf = (ctx: RouteCtx): TrqpReader =>
  dbReader(ctx.db, ctx.state, resolverCredentials(ctx.db, ctx.state))

const header = (ctx: RouteCtx): string[] | undefined => {
  const value = ctx.headers['at-block-height']
  return value === undefined ? undefined : [Array.isArray(value) ? value.join(', ') : value]
}

// A TRQP method: the POST body is JSON whatever the Content-Type; a request the profile rejects is a 400
export async function answer(
  ctx: RouteCtx,
  method: (reader: TrqpReader, body: unknown, header: string[] | undefined) => Promise<TrqpResponse>
): Promise<Record<string, unknown>> {
  try {
    const out = await method(readerOf(ctx), parseBody(ctx.bodyText ?? ''), header(ctx))
    return out.body
  } catch (error) {
    if (error instanceof TrqpBadRequest) throw badRequest(error.message)
    throw error
  }
}
