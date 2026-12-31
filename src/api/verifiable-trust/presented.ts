// List Presented Credentials: the DIDs that publish credentials of given schemas as Linked VPs, with the kept results.
// Read through the evaluator at the response block; nothing is fetched.
import { Buffer } from 'node:buffer'
import type { EvalCx } from '../../resolver/eval/context'
import type { CredLocal } from '../../resolver/eval/credential'
import type { CredResult, LocalCreds } from '../../resolver/eval/evaluator'
import type { Ns } from '../../resolver/eval/types'
import { signedAt } from '../../resolver/eval/util'
import { SELF_PRESENTATION } from '../../resolver/presented_index'
import { stable } from '../../resolver/stream'
import { badRequest, notFound } from '../framework/errors'
import type { RouteCtx } from '../framework/route'
import { type PresentedMemo, presentedMemo, stampOf } from '../trust/cache'
import { sectionsParser, serviceTypesParser, type TrustRequest, type TrustSection } from '../trust/params'
import { trustDataOf } from './envelope'
import {
  boolParam,
  cursorParam,
  didList,
  digestParam,
  isStoredId,
  limitParam,
  p,
  schemaIdList,
  strictList,
  textDigest,
} from './params'
import type { VtPorts, VtView } from './types'

type Json = Record<string, unknown>

export interface PresentedParams {
  jsonSchemaDigestSri?: string
  schemaIds?: string[]
  ecosystemIds?: string[]
  ecosystemDids?: string[]
  credentialTrusted?: boolean
  didTrusted?: boolean
  credentialClaims?: boolean
  trustSections?: TrustSection[]
  trustServiceTypes?: string[]
  cursor?: string
  limit?: number
}

// Does the DID match the ecosystem at T: the current or a former identifier of its vs_id, or the identifier the former
// entry held at the block of a move, within the window of that move
async function matchesEcosystem(cx: EvalCx, did: string, ecosystemId: string): Promise<boolean> {
  const eco = await cx.ecosystem(ecosystemId)
  if (!eco) return false
  if ((await cx.entriesOf(did)).some((e) => e.vsId === eco.vsId)) return true
  const rows = await cx.rows(did)
  return eco.moves.some(
    (m) =>
      m.transitionUntil !== null &&
      cx.time < m.transitionUntil &&
      rows.some(
        (r) =>
          r.vsId === m.formerVsId &&
          r.acquiredHeight <= m.untilHeight &&
          (r.replacedHeight === null || r.replacedHeight > m.untilHeight)
      )
  )
}

// The credentials a DID presents itself: those of its Linked VPs under a `#vpr-schemas-…-vtc-vp` fragment that were
// fetched and signed by its controller at T
function presentedByItself(local: LocalCreds, at: Ns): CredLocal[] {
  const keys = new Set(
    (local.material?.presentations ?? [])
      .filter((p) => p.fetched && signedAt(p, at) && SELF_PRESENTATION.test(p.serviceId))
      .flatMap((p) => p.credentialKeys)
  )
  return local.creds.filter((c) => keys.has(c.cred.key))
}

const encodeCursor = (fingerprint: string, vsId: string): string =>
  Buffer.from(JSON.stringify([fingerprint, vsId])).toString('base64url')

function decodeCursor(text: string, fingerprint: string): string {
  let v: unknown
  try {
    v = JSON.parse(Buffer.from(text, 'base64url').toString('utf8'))
  } catch {
    throw badRequest('cursor is not valid')
  }
  if (!Array.isArray(v) || v.length !== 2 || v[0] !== fingerprint || typeof v[1] !== 'string' || !isStoredId(v[1])) {
    throw badRequest('cursor is not valid')
  }
  return v[1]
}

interface Listed {
  did: string
  vsId: string
  kept: CredResult[]
}

export async function listPresented(
  ports: VtPorts,
  params: PresentedParams,
  height: number,
  memo?: PresentedMemo
): Promise<Record<string, unknown>> {
  if ((params.jsonSchemaDigestSri === undefined) === (params.schemaIds === undefined)) {
    throw badRequest('exactly one of jsonSchemaDigestSri and schemaIds is required')
  }
  if (params.schemaIds !== undefined && params.schemaIds.length === 0) throw badRequest('schemaIds must not be empty')
  const sections = new Set<TrustSection>(params.trustSections ?? [])
  if (params.trustServiceTypes !== undefined && !sections.has('services')) {
    throw badRequest('trustServiceTypes needs the services section')
  }
  const { cursor, limit, ...rest } = params
  const fingerprint = textDigest(stable(rest))
  let after = cursor === undefined ? null : decodeCursor(cursor, fingerprint)

  const view = await ports.viewAt(height)
  const { cx, ev } = view.resolver
  const schemaIds = new Set<string>()
  if (params.schemaIds !== undefined) {
    for (const id of params.schemaIds) {
      if ((await cx.schema(id)) === null) throw notFound(`credential schema ${id} does not exist at block ${height}`)
      schemaIds.add(id)
    }
  } else for (const id of await view.sel.schemasByDigest(params.jsonSchemaDigestSri as string)) schemaIds.add(id)

  const byEcosystem = params.ecosystemIds !== undefined || params.ecosystemDids !== undefined
  const ecosystemKept = new Map<string, Promise<boolean>>()
  const passesEcosystem = (ecosystemId: string | null): Promise<boolean> => {
    if (!byEcosystem) return Promise.resolve(true)
    if (ecosystemId === null) return Promise.resolve(false)
    let known = ecosystemKept.get(ecosystemId)
    if (!known) {
      known = (async () => {
        if (params.ecosystemIds?.includes(ecosystemId) === true) return true
        for (const d of params.ecosystemDids ?? []) if (await matchesEcosystem(cx, d, ecosystemId)) return true
        return false
      })()
      ecosystemKept.set(ecosystemId, known)
    }
    return known
  }
  const wantTrusted = params.credentialTrusted ?? true

  // what the kept results of an entry depend on
  const keptKey = memo
    ? `k${stable({ s: [...schemaIds], t: wantTrusted, d: params.didTrusted, i: params.ecosystemIds, e: params.ecosystemDids })}`
    : ''
  // The kept results of an entry the index names; null when it is not listed
  const keptOf = (ref: { did: string; vsId: string }): Promise<Listed | null> =>
    memo ? memo(`${keptKey}\0${ref.vsId}\0${ref.did}`, () => keptOfEntry(ref)) : keptOfEntry(ref)
  const keptOfEntry = async (ref: { did: string; vsId: string }): Promise<Listed | null> => {
    const own = presentedByItself(await ev.localCreds(ref), cx.time).filter(
      (c) => c.schema !== null && schemaIds.has(c.schema.id)
    )
    const kept: CredResult[] = []
    for (const c of own) {
      const r = await ev.result(c)
      if (wantTrusted && r.trusted !== true) continue
      if (!(await passesEcosystem(c.schema?.ecosystemId ?? null))) continue
      kept.push(r)
    }
    if (kept.length === 0) return null
    if (params.didTrusted !== undefined && (await ev.trusted(ref)) !== params.didTrusted) return null
    return { ...ref, kept }
  }

  // the DIDs listed, by vsId, until one more than a page; the entries come from the index, a batch at a time
  const size = limit ?? 100
  const listed: Listed[] = []
  let more = false
  while (!more) {
    const want = Math.max(size + 1 - listed.length, 16)
    const ids = [...schemaIds]
    const from = after
    const batch = memo
      ? await memo(`p${ids.join(',')}\0${from}\0${want}`, () => view.sel.presentingEntries(ids, from, want))
      : await view.sel.presentingEntries(ids, from, want)
    for (const item of await Promise.all(batch.map(keptOf))) {
      if (item === null) continue
      if (listed.length === size) {
        more = true
        break
      }
      listed.push(item)
    }
    if (batch.length < want) break
    after = batch[batch.length - 1].vsId
  }

  const request: TrustRequest = {
    full: false,
    sections,
    serviceTypes: params.trustServiceTypes ?? null,
    claims: params.credentialClaims === true,
  }
  const itemKey = memo ? `i${keptKey}${stable(rest)}` : ''
  const items = await Promise.all(
    listed.map((l) =>
      memo
        ? memo(`${itemKey}\0${l.vsId}\0${l.did}`, () => itemOf(view, l, params, request))
        : itemOf(view, l, params, request)
    )
  )
  return {
    atBlock: String(height),
    items,
    nextCursor: more ? encodeCursor(fingerprint, listed[listed.length - 1].vsId) : null,
  }
}

async function itemOf(view: VtView, l: Listed, params: PresentedParams, request: TrustRequest): Promise<Json> {
  const { resolver } = view
  const data = await trustDataOf(resolver, l.vsId, request)
  if (data === null) throw new Error(`entry ${l.vsId} does not resolve as ${l.did}`)
  const { did, vsId, corporationId, trusted, evaluatedAtTime, evaluatedAtBlock, expiresAtTime, failure, ...sections } =
    data
  const show = { credentialClaims: params.credentialClaims === true, evidence: request.sections.has('evidence') }
  const credentials = await Promise.all(l.kept.map((r) => resolver.credentialJson(r, show)))
  return {
    did,
    vsId,
    corporationId,
    trusted,
    evaluatedAtTime,
    evaluatedAtBlock,
    expiresAtTime,
    failure,
    credentials,
    ...sections,
  }
}

export const presentedParams = () => [
  p('jsonSchemaDigestSri', digestParam),
  p('schemaIds', schemaIdList),
  p(
    'ecosystemIds',
    strictList((v) => /^[0-9]+$/.test(v), 'a decimal id', 10_000)
  ),
  p('ecosystemDids', didList),
  p('credentialTrusted', boolParam),
  p('didTrusted', boolParam),
  p('credentialClaims', boolParam),
  p('trustSections', sectionsParser),
  p('trustServiceTypes', serviceTypesParser),
  p('cursor', cursorParam),
  p('limit', limitParam(1, 1024)),
]

export const presentedHandler =
  (portsFor: (ctx: RouteCtx) => VtPorts) =>
  async (ctx: RouteCtx): Promise<Record<string, unknown>> =>
    listPresented(portsFor(ctx), ctx.params as PresentedParams, ctx.height, presentedMemo(ctx, await stampOf(ctx)))
