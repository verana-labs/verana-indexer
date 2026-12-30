import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
// Seams of the M8 spec suite for the evaluator: the State of a test point is read through a StateReader
import { parseTimeNs } from '../../src/core/decode/time'
import {
  createResolver,
  matchesQuery as matchesQueryLib,
  normaliseWords as normaliseWordsLib,
} from '../../src/resolver/eval'
import type {
  AcceptanceRow,
  AccreditationRole,
  EvalContext,
  FetchError,
  IdentifierRow,
  ResolveRequest,
  StateReader,
  VtjscListing,
  VtjscRow,
} from '../../src/resolver/eval/types'
import { compareIds } from '../../src/resolver/eval/util'
import { type ListingWorld, qualifiesForListing } from '../../src/resolver/eval/vtjscs'
import { schemaIdOfRef } from '../../src/resolver/material/vtjsc'
import { ecosystemMatchOf } from '../../src/resolver/state/ecosystem_match'
import type {
  BlockInput,
  CredentialsOfResult,
  EvalPoint,
  Outcome,
  ResolvedNames,
  Selector,
  SubscriptionSpec,
} from '../spec/m8/_contract'
import { documentOf, identityOf, instantNs, modelDigest, schemaTextOf, timeAt } from '../spec/m8/_world'

export interface ModelKey {
  verificationMethod: string
  key: string
  expires?: string | null
  revoked?: string | null
}
export const keyOfModel = (k: ModelKey) => ({
  verificationMethod: k.verificationMethod,
  digestSri: modelDigest(k.key),
  expires: k.expires ?? null,
  revoked: k.revoked ?? null,
})

export const digestSriOf = (s: string): string => `sha384-${createHash('sha384').update(s).digest('base64')}`
const ns = (iso: string | null): bigint | null => (iso === null ? null : parseTimeNs(iso))
// Test digests are opaque strings; the evaluator reads base64
const b64 = (s: string): string => Buffer.from(s, 'utf8').toString('base64')

export const presentedIds = (
  e: { credentials: { key: string; id: string | null }[] },
  p: { credentialKeys: string[]; credentialIds?: (string | null)[] }
): (string | null)[] =>
  p.credentialIds ?? p.credentialKeys.map((k) => e.credentials.find((c) => c.key === k)?.id ?? null)

// What a VTJSC record stores besides its bytes: the schema its reference names when that schema existed, and per ecosystem
// the block of its first qualifying copy (every block from 0 when the model does not say)
export function storedVtjsc(
  s: EvalPoint['state'],
  vprId: string,
  r: EvalPoint['state']['vtjsc'][number]
): { vprSchemaId: string | null; listedFrom: Record<string, number> } {
  const id = r.resolves ? schemaIdOfRef(r.vprRef, vprId) : null
  const named = id !== null && s.schemas.some((x) => x.id === String(id)) ? String(id) : null
  const vprSchemaId = r.vprSchemaId === undefined ? named : r.vprSchemaId
  const ecosystemId = s.schemas.find((x) => x.id === vprSchemaId)?.ecosystemId
  const world: ListingWorld = {
    ecosystemOf: (schemaId) => s.schemas.find((x) => x.id === schemaId)?.ecosystemId ?? null,
    identifiersOf: (eco) => {
      const e = s.ecosystems.find((x) => x.id === eco)
      const entries = new Set([e?.vsId, ...(e?.vsHistory.map((h) => h.vsId) ?? [])])
      return new Set(s.services.filter((x) => entries.has(x.id)).flatMap((x) => x.vids.map((v) => v.vid)))
    },
  }
  const qualifies =
    ecosystemId !== undefined &&
    qualifiesForListing({ schemaId: vprSchemaId, signerDid: r.signerDid, proofValid: r.proof.ok }, ecosystemId, world)
  return {
    vprSchemaId,
    listedFrom: r.listedFrom ?? (qualifies && ecosystemId !== undefined ? { [ecosystemId]: 0 } : {}),
  }
}

// The block of the fetch of a presentation in force and its time: the DID Document's block unless the model says
export function fetchOf(
  clock: EvalPoint['clock'],
  e: EvalPoint['state']['evaluations'][number],
  x: { fetched: boolean; fetchedAtBlock?: number | null; fetchedAtTime?: string | null }
): { fetchedAtBlock: number | null; fetchedAtTime: bigint | null } {
  const block = x.fetched ? (x.fetchedAtBlock !== undefined ? x.fetchedAtBlock : e.didDocumentFetchedAtBlock) : null
  const iso = x.fetchedAtTime !== undefined ? x.fetchedAtTime : block === null ? null : timeAt(clock, block)
  return { fetchedAtBlock: block, fetchedAtTime: iso === null ? null : parseTimeNs(iso) }
}

// The schema the record of a credential named at the last fetch of its DID's material: the one the record names now
// unless the model says
export function storedSchemaOf(
  s: EvalPoint['state'],
  vprId: string,
  c: { vtjscUrl: string | null; vtjscSchemaId?: string | null }
): string | null {
  if (c.vtjscSchemaId !== undefined) return c.vtjscSchemaId
  const r = c.vtjscUrl === null ? undefined : s.vtjsc.find((v) => v.url === c.vtjscUrl)
  const id = r?.resolves ? schemaIdOfRef(r.vprRef, vprId) : null
  return id === null ? null : String(id)
}

export function readerOf(p: EvalPoint): StateReader {
  const s = p.state
  const H = p.height
  const at = (h: number): bigint => parseTimeNs(timeAt(p.clock, h))
  const entryRows = (vsId: string) => s.services.find((x) => x.id === vsId)
  const currentOf = (vsId: string): string => {
    const e = entryRows(vsId)
    const open = e?.vids.filter((v) => v.acquiredHeight <= H && (v.replacedHeight === null || v.replacedHeight > H))
    return open?.length ? open[open.length - 1].vid : (e?.vids[0]?.vid ?? '')
  }
  const accreditation = (a: EvalPoint['state']['accreditations'][number]) => ({
    id: a.id,
    schemaId: a.schemaId,
    role: a.role,
    vsId: a.vsId,
    validatorAccreditationId: a.validatorAccreditationId,
    effectiveFrom: ns(a.effectiveFrom),
    effectiveUntil: ns(a.effectiveUntil),
    recognized: a.recognized,
    excludedAbove: a.excludedAbove,
    ...(a.excludedAboveKind ? { excludedAboveKind: a.excludedAboveKind } : {}),
    ...(a.excludedAboveAt ? { excludedAboveAt: a.excludedAboveAt } : {}),
    deleted: a.deleted,
    deletedAt: a.deletedHeight == null ? null : at(a.deletedHeight),
  })
  const proof = (x: {
    ok: boolean | null
    error?: string | null
    verificationMethod: string | null
    key: string | null
    keys?: ModelKey[]
  }) => ({
    ok: x.ok,
    ...(x.keys ? { keys: x.keys.map(keyOfModel) } : {}),
    ...(x.error === undefined ? {} : { error: x.error }),
    verificationMethod: x.verificationMethod,
    digestSri: x.key === null ? null : modelDigest(x.key),
  })
  const vtjscRow = (r: EvalPoint['state']['vtjsc'][number]): VtjscRow => ({
    url: r.url,
    resolves: r.resolves,
    vprRef: r.vprRef,
    digestSri: r.digestSri,
    signerDid: r.signerDid,
    ...storedVtjsc(s, p.vprId, r),
    proof: proof(r.proof),
  })
  return {
    async identifierRows(vid) {
      const out: IdentifierRow[] = []
      for (const e of s.services) {
        for (const v of e.vids) {
          if (v.vid !== vid || v.acquiredHeight > H) continue
          const replaced = v.replacedHeight !== null && v.replacedHeight <= H
          out.push({
            vsId: e.id,
            corporationId: e.corporationId,
            vid,
            currentVid: currentOf(e.id),
            acquiredAt: at(v.acquiredHeight),
            acquiredHeight: v.acquiredHeight,
            replacedAt: replaced ? at(v.replacedHeight as number) : null,
            replacedHeight: replaced ? v.replacedHeight : null,
            replacedOrder: replaced ? BigInt(v.replacedHeight as number) : null,
            transitionUntil: replaced ? ns(v.transitionUntil) : null,
          })
        }
      }
      return out
    },
    async entry(vsId) {
      const e = entryRows(vsId)
      return e ? { vsId, corporationId: e.corporationId, currentVid: currentOf(vsId) } : null
    },
    async schema(id) {
      const x = s.schemas.find((v) => v.id === id)
      return x
        ? {
            id: x.id,
            ecosystemId: x.ecosystemId,
            presentationMode: x.presentationMode,
            credentialFormat: x.credentialFormat,
            credentialAnchoring: x.credentialAnchoring,
            digestAlgorithm: x.digestAlgorithm,
            issuerOnboardingMode: x.issuerOnboardingMode,
            holderOnboardingMode: x.holderOnboardingMode,
            jsonSchemaDigestSri: x.jsonSchemaDigestSri,
            ecsKind: x.ecsKind,
          }
        : null
    },
    async jsonSchema(id) {
      const x = s.schemas.find((v) => v.id === id)
      return x ? schemaTextOf(x) : null
    },
    async ecosystem(id) {
      const e = s.ecosystems.find((v) => v.id === id)
      return e
        ? {
            id: e.id,
            vsId: e.vsId,
            moves: e.vsHistory
              .filter((h) => h.untilHeight !== null && h.untilHeight <= H)
              .map((h) => ({
                formerVsId: h.vsId,
                untilHeight: h.untilHeight as number,
                until: at(h.untilHeight as number),
                transitionUntil: ns(h.transitionUntil),
              })),
          }
        : null
    },
    async vtjsc(url) {
      const r = s.vtjsc.find((v) => v.url === url)
      return r ? vtjscRow(r) : null
    },
    async ecosystemsOf(did) {
      const rows = await this.identifierRows(did)
      const out: string[] = []
      for (const e of [...s.ecosystems].sort((a, b) => compareIds(a.id, b.id))) {
        const moves = (await this.ecosystem(e.id))?.moves ?? []
        if (ecosystemMatchOf(rows, instantNs(p.time), e.vsId, moves)) out.push(e.id)
      }
      return out
    },
    async vtjscsOf(did) {
      const identified = await this.ecosystemsOf(did)
      const ecosystems = s.ecosystems.filter((e) => identified.includes(e.id))
      const out: VtjscListing[] = []
      for (const r of s.vtjsc) {
        const row = vtjscRow(r)
        const schema = s.schemas.find((x) => x.id === row.vprSchemaId)
        if (schema === undefined || r.signerDid === null || !ecosystems.some((e) => e.id === schema.ecosystemId))
          continue
        const from = row.listedFrom[schema.ecosystemId]
        if (from === undefined || from > H) continue
        const used = proof(r.proof)
        const methods =
          used.keys ??
          (used.verificationMethod && used.digestSri
            ? [{ verificationMethod: used.verificationMethod, digestSri: used.digestSri, expires: null, revoked: null }]
            : [])
        out.push({
          url: r.url,
          schemaId: schema.id,
          digestSriMatches: r.digestSri === schema.jsonSchemaDigestSri,
          issuer: r.signerDid,
          proofFailure:
            r.proof.ok === true
              ? null
              : r.proof.error === 'DID_DOCUMENT_NOT_FETCHED' || r.proof.error === 'DID_METHOD_NOT_ALLOWED'
                ? r.proof.error
                : 'VTJSC_SIGNATURE_INVALID',
          verificationMethods:
            r.proof.ok === true && methods.length > 0
              ? methods.map((k) => ({
                  id: k.verificationMethod,
                  digestSri: k.digestSri,
                  expires: k.expires,
                  revoked: k.revoked,
                }))
              : null,
          error: null,
        })
      }
      return out.sort((a, b) => (a.url < b.url ? -1 : 1))
    },
    async material(did) {
      const e = s.evaluations.find((v) => v.did === did)
      if (!e) return null
      return {
        did,
        didDocumentFetchedAtBlock: e.didDocumentFetchedAtBlock,
        didDocumentError: e.didDocumentError as FetchError | null,
        keys: e.keys.map((k) => ({
          id: k,
          digestSri: modelDigest(k),
          expires: e.keyDates?.[k]?.expires ?? null,
          revoked: e.keyDates?.[k]?.revoked ?? null,
        })),
        services: e.services,
        presentations: e.presentations.map((x) => ({
          serviceId: x.serviceId,
          endpoint: x.endpoint,
          fetched: x.fetched,
          ...fetchOf(p.clock, e, x),
          signatureValid: x.signatureValid,
          proofKeys:
            x.fetched && x.signatureValid === true
              ? (x.proofKeys ?? [{ verificationMethod: `${did}#k1`, key: `${did}#k1` }]).map(keyOfModel)
              : null,
          error: x.error as FetchError | null,
          credentialKeys: x.credentialKeys.map((k) => {
            const c = e.credentials.find((v) => v.key === k)
            return c ? identityOf(c) : k
          }),
          credentialIds: x.fetched ? presentedIds(e, x) : [],
          notYetValid: (x.notYetValid ?? []).map((n) => ({
            id: n.id,
            digestSri: digestSriOf(n.id ?? ''),
            validFrom: ns(n.validFrom) as bigint,
            vtjscUrl: n.vtjscUrl ?? null,
          })),
        })),
        credentials: e.credentials.map((c) => ({
          key: identityOf(c),
          digestSri: digestSriOf(identityOf(c)),
          id: c.id,
          container: c.container,
          issuerDid: c.issuerDid,
          subjectId: c.subjectId,
          vtjscUrl: c.vtjscUrl,
          validFrom: ns(c.validFrom),
          validUntil: ns(c.validUntil),
          datesValid: c.datesValid ?? true,
          validUntilRest: false,
          claims: c.claims,
          document: documentOf(c),
          digests: c.digests ? { sha384: b64(c.digests.sha384), sha512: b64(c.digests.sha512) } : null,
          proof: proof(c.proof),
          vtjscSchemaId: storedSchemaOf(s, p.vprId, c),
          unlisted: c.unlisted ?? null,
        })),
      }
    },
    async conformance() {
      return null
    },
    async anchorings(digest) {
      return s.anchorings
        .filter((a) => b64(a.digest) === digest && a.height <= H)
        .sort((a, b) => a.height - b.height || a.msgIndex - b.msgIndex)
        .map((a) => ({
          txHash: a.txHash.toUpperCase(),
          height: a.height,
          time: at(a.height),
          msgIndex: a.msgIndex,
          exchangeId: a.exchangeId,
          payerVsId: a.payerVsId,
          schemaId: a.schemaId,
          digest: b64(a.digest),
          issuerAccreditationId: a.issuerAccreditationId,
          issuerVsId: a.issuerVsId,
          credentialValidUntil: ns(a.credentialValidUntil),
          digestEntryId: a.digestEntryId,
        }))
    },
    async digestRow(id) {
      const d = s.digests.find((v) => v.id === id)
      return d
        ? {
            id: d.id,
            digest: b64(d.digest),
            vsId: d.vsId,
            schemaId: d.schemaId,
            createdAt: at(d.createdHeight),
            revoked: ns(d.revoked),
            expires: ns(d.expires),
            deleted: d.deleted,
            deletedAt: d.deletedHeight === null ? null : at(d.deletedHeight),
            endReason: d.endReason,
          }
        : null
    },
    async accreditation(id) {
      const a = s.accreditations.find((v) => v.id === id)
      return a ? accreditation(a) : null
    },
    async accreditationsOf(vsIds, schemaId, role: AccreditationRole) {
      return s.accreditations
        .filter((a) => vsIds.includes(a.vsId) && a.schemaId === schemaId && a.role === role)
        .map(accreditation)
    },
    async participationExcluded(vsId, schemaId, role) {
      return s.participations.some((x) => x.vsId === vsId && x.schemaId === schemaId && x.role === role && x.excluded)
    },
    async corporationExcluded(corporationId) {
      return s.corporations.find((c) => c.id === corporationId)?.deposit?.excluded ?? false
    },
    async acceptance(ecosystemId, corporationId): Promise<AcceptanceRow> {
      const a = s.acceptances.find((x) => x.ecosystemId === ecosystemId && x.corporationId === corporationId)
      if (!a)
        return {
          outcome: 'not_accepted',
          isController: false,
          versionInForce: 1,
          acceptedVersion: null,
          acceptanceDeadline: null,
        }
      return {
        outcome: a.outcome,
        isController: a.isController,
        versionInForce: a.versionInForce,
        acceptedVersion: a.acceptedVersion,
        acceptanceDeadline: ns(a.acceptanceDeadline),
      }
    },
  }
}

export const contextOf = (p: EvalPoint): EvalContext => ({
  vprId: p.vprId,
  height: p.height,
  time: instantNs(p.time),
  ecsWhitelist: p.state.ecsWhitelist,
  historyComplete: p.state.historyComplete,
})

const resolverOf = (p: EvalPoint) => createResolver(readerOf(p), contextOf(p))

const problem = (status: number, title: string): Outcome => ({ status, body: { status, title } })

export async function evaluate(point: EvalPoint, body: Record<string, unknown>): Promise<Outcome> {
  if (typeof body.did !== 'string' || !/^[A-Za-z][A-Za-z0-9+.-]*:/.test(body.did)) return problem(400, 'bad request')
  const auth = body.issuerAuthorizations
  let issuerAuthorizations: ResolveRequest['issuerAuthorizations']
  if (auth === true) return problem(400, 'bad request')
  if (auth && typeof auth === 'object') {
    const ids = (auth as { schemaIds?: unknown }).schemaIds
    if (!Array.isArray(ids) || ids.length === 0) return problem(400, 'bad request')
    issuerAuthorizations = { schemaIds: ids as string[] }
  }
  const out = await resolverOf(point).resolve({
    did: body.did,
    vsId: typeof body.vsId === 'string' ? body.vsId : undefined,
    credentialClaims: body.credentialClaims === true,
    evidence: body.evidence === true,
    presentations: body.presentations === true,
    services: body.services === true,
    issuerAuthorizations,
  })
  if (out.kind === 'not_found') return problem(404, 'not found')
  if (out.kind === 'bad_vs_id') return problem(400, 'vsId is not an entry the DID matches')
  return { status: 200, body: out.body }
}

export async function credentialsOf(point: EvalPoint, did: string, vsId: string): Promise<CredentialsOfResult[]> {
  return resolverOf(point).credentialsOf(did, vsId)
}

export async function resolvedNames(point: EvalPoint, vsId: string): Promise<ResolvedNames | null> {
  return resolverOf(point).namesOf(vsId)
}

export const normaliseWords = async (s: string): Promise<string[]> => normaliseWordsLib(s)

export const matchesQuery = async (
  q: string,
  names: { service: string | null; controller: string | null },
  vid: string
): Promise<boolean> => matchesQueryLib(q, names, vid)

export async function selectPairs(
  prev: EvalPoint | null,
  cur: EvalPoint,
  selector: Selector
): Promise<{ did: string; vsId: string }[]> {
  const { selectPairsImpl } = await import('./m8_stream')
  return selectPairsImpl(prev, cur, selector)
}

export async function changesAt(
  prev: EvalPoint,
  cur: EvalPoint,
  block: BlockInput,
  sub: SubscriptionSpec
): Promise<unknown[]> {
  return (await import('./m8_stream')).changesAtImpl(prev, cur, block, sub)
}

export { advance, startWorldApi } from './world_seed'
