// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
import type { Api } from '../m1b/_harness'
import type { Res } from '../m1b/_http'

export { AT, at, expectOk, expectProblem, get, type Res, sleep } from '../m1b/_http'

export async function postRaw(
  api: Pick<Api, 'url'>,
  path: string,
  text: string,
  headers: Record<string, string> = {}
): Promise<Res> {
  const res = await fetch(`${api.url}${path}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...headers },
    body: text,
  })
  const out = await res.text()
  let json: any
  try {
    json = JSON.parse(out)
  } catch {
    json = undefined
  }
  return { status: res.status, headers: res.headers, text: out, json }
}

export const post = (
  api: Pick<Api, 'url'>,
  path: string,
  body: unknown,
  headers: Record<string, string> = {}
): Promise<Res> => postRaw(api, path, JSON.stringify(body), headers)

export const RESOLVE = '/v5/verifiable-trust/resolve'
export const CHANGES = '/v5/verifiable-trust/changes'
export const DIDS = '/v5/verifiable-trust/dids'
export const PRESENTED = '/v5/verifiable-trust/presented-credentials'
export const SUBSCRIBE = '/v5/verifiable-trust/subscribe'
