// List Indexed DIDs: every current identifier of every entry and every former one within its window, at one block
import { Buffer } from 'node:buffer'
import { isoOrNull } from '../../resolver/eval/util'
import { stable } from '../../resolver/stream'
import { badRequest } from '../framework/errors'
import type { RouteCtx } from '../framework/route'
import { accountList, cursorParam, didList, enumParam, idParam, isStoredId, limitParam, p, textDigest } from './params'
import type { DidRow, DidsAfter, Selector, VtPorts } from './types'

export interface ListDidsParams extends Selector {
  match?: 'CURRENT' | 'FORMER'
  cursor?: string
  limit?: number
}

const encodeCursor = (fingerprint: string, item: DidRow): string =>
  Buffer.from(JSON.stringify([fingerprint, item.vsId, item.match, item.acquired, item.did])).toString('base64url')

function decodeCursor(text: string, fingerprint: string): DidsAfter {
  let v: unknown
  try {
    v = JSON.parse(Buffer.from(text, 'base64url').toString('utf8'))
  } catch {
    throw badRequest('cursor is not valid')
  }
  if (
    !Array.isArray(v) ||
    v.length !== 5 ||
    v[0] !== fingerprint ||
    typeof v[1] !== 'string' ||
    !isStoredId(v[1]) ||
    (v[2] !== 'CURRENT' && v[2] !== 'FORMER') ||
    !Number.isSafeInteger(v[3]) ||
    v[3] < 0 ||
    typeof v[4] !== 'string' ||
    v[4].includes('\u0000')
  ) {
    throw badRequest('cursor is not valid')
  }
  return { did: v[4], vsId: v[1], match: v[2], acquired: v[3] }
}

export async function listIndexedDids(
  ports: VtPorts,
  params: ListDidsParams,
  height: number
): Promise<Record<string, unknown>> {
  const { match, cursor, limit, ...selector } = params
  const fingerprint = textDigest(stable({ selector, match: match ?? null }))
  const after = cursor === undefined ? null : decodeCursor(cursor, fingerprint)
  const size = limit ?? 1000
  const rows = await ports.indexedDids(height, selector, match, after, size + 1)
  const page = rows.slice(0, size)
  return {
    atBlock: String(height),
    dids: page.map((r) => ({
      did: r.did,
      vsId: r.vsId,
      corporationId: r.corporationId,
      match: r.match,
      transitionUntil: r.match === 'FORMER' ? isoOrNull(r.transitionUntil) : null,
    })),
    nextCursor: rows.length > size ? encodeCursor(fingerprint, page[page.length - 1]) : null,
  }
}

export const didsParams = () => [
  p('dids', didList),
  p('corporationId', idParam),
  p('vsAccounts', accountList),
  p('match', enumParam(['CURRENT', 'FORMER'] as const)),
  p('cursor', cursorParam),
  p('limit', limitParam(1, 10_000)),
]

export const didsHandler =
  (portsFor: (ctx: RouteCtx) => VtPorts) =>
  (ctx: RouteCtx): Promise<Record<string, unknown>> =>
    listIndexedDids(portsFor(ctx), ctx.params as ListDidsParams, ctx.height)
