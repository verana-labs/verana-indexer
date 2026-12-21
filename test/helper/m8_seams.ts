import { Buffer } from 'node:buffer'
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
} from '../../src/resolver/eval/types'
import { type ListingWorld, listed as listedRecord } from '../../src/resolver/eval/vtjscs'
import { schemaIdOfRef } from '../../src/resolver/material/vtjsc'
import type {
  BlockInput,
  CredentialsOfResult,
  EvalPoint,
  Outcome,
  ResolvedNames,
  Selector,
  SubscriptionSpec,
} from '../spec/m8/_contract'
import { documentOf, instantNs, modelDigest, schemaTextOf, timeAt } from '../spec/m8/_world'

const ns = (iso: string | null): bigint | null => (iso === null ? null : parseTimeNs(iso))
// Test digests are opaque strings; the evaluator reads base64
const b64 = (s: string): string => Buffer.from(s, 'utf8').toString('base64')

export const presentedIds = (
  e: { credentials: { key: string; id: string | null }[] },
  p: { credentialKeys: string[]; credentialIds?: (string | null)[] }
): (string | null)[] =>
  p.credentialIds ?? p.credentialKeys.map((k) => e.credentials.find((c) => c.key === k)?.id ?? null)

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
    keys?: { verificationMethod: string; key: string }[]
  }) => ({
    ok: x.ok,
    ...(x.keys
      ? { keys: x.keys.map((k) => ({ verificationMethod: k.verificationMethod, digestSri: modelDigest(k.key) })) }
      : {}),
    ...(x.error === undefined ? {} : { error: x.error }),
    verificationMethod: x.verificationMethod,
    digestSri: x.key === null ? null : modelDigest(x.key),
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
                transitionUntil: ns(h.transitionUntil),
              })),
          }
        : null
    },
    async vtjsc(url) {
      const r = s.vtjsc.find((v) => v.url === url)
      return r ? { ...r, proof: proof(r.proof) } : null
    },
    async vtjscsOf(vsId) {
      const ecosystems = s.ecosystems.filter((e) => e.vsId === vsId)
      const world: ListingWorld = {
        ecosystemOf: (schemaId) => s.schemas.find((x) => x.id === schemaId)?.ecosystemId ?? null,
        identifiersOf: (ecosystemId) => {
          const e = s.ecosystems.find((x) => x.id === ecosystemId)
          const entries = new Set([e?.vsId, ...(e?.vsHistory.map((h) => h.vsId) ?? [])])
          return new Set(s.services.filter((x) => entries.has(x.id)).flatMap((x) => x.vids.map((v) => v.vid)))
        },
      }
      const out: VtjscListing[] = []
      for (const r of s.vtjsc) {
        const schemaId = schemaIdOfRef(r.vprRef, p.vprId)
        const schema = s.schemas.find((x) => x.id === String(schemaId))
        if (schema === undefined || r.signerDid === null || !ecosystems.some((e) => e.id === schema.ecosystemId))
          continue
        const version = { schemaId: schema.id, signerDid: r.signerDid, proofValid: r.proof.ok }
        if (!listedRecord([version], schema.ecosystemId, world)) continue
        const used = proof(r.proof)
        out.push({
          url: r.url,
          schemaId: schema.id,
          digestSriMatches: r.digestSri === schema.jsonSchemaDigestSri,
          issuer: r.signerDid,
          proofFailure:
            r.proof.ok === true
              ? null
              : r.proof.error === 'DID_DOCUMENT_NOT_FETCHED'
                ? 'DID_DOCUMENT_NOT_FETCHED'
                : 'VTJSC_SIGNATURE_INVALID',
          verificationMethod:
            r.proof.ok === true && used.verificationMethod && used.digestSri
              ? { id: used.verificationMethod, digestSri: used.digestSri }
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
        keys: e.keys.map((k) => ({ id: k, digestSri: modelDigest(k) })),
        services: e.services,
        presentations: e.presentations.map((x) => ({
          serviceId: x.serviceId,
          endpoint: x.endpoint,
          fetched: x.fetched,
          signatureValid: x.signatureValid,
          error: x.error as FetchError | null,
          credentialKeys: x.credentialKeys,
          credentialIds: x.signatureValid === true ? presentedIds(e, x) : [],
          notYetValid: (x.notYetValid ?? []).map((n) => ({ id: n.id, validFrom: ns(n.validFrom) as bigint })),
        })),
        credentials: e.credentials.map((c) => ({
          key: c.key,
          id: c.id,
          container: c.container,
          issuerDid: c.issuerDid,
          subjectId: c.subjectId,
          vtjscUrl: c.vtjscUrl,
          validFrom: ns(c.validFrom),
          validUntil: ns(c.validUntil),
          validUntilRest: false,
          claims: c.claims,
          document: documentOf(c),
          digests: c.digests ? { sha384: b64(c.digests.sha384), sha512: b64(c.digests.sha512) } : null,
          proof: proof(c.proof),
        })),
      }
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
