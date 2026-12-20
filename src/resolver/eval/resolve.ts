// Library entry points: Resolve and the reads that TRQP and the trust enrichments of other methods use. Every function
// of one Resolver shares the reads and the verdicts of its request.
import { issuerAuthorization } from './authorization'
import type { CheckTable } from './check_table'
import { EvalCx } from './context'
import { type CredResult, Evaluator, type PairEval } from './evaluator'
import type { Exclusion } from './exclusion'
import { chooseEntry, type EntryMatch, groupByEntry, lastHolder, lookup } from './matching'
import { resolvedNamesOf } from './names'
import type {
  CredentialsOfResult,
  EvalContext,
  Failure,
  PairRef,
  ResolvedNames,
  ResolveOutcome,
  ResolveRequest,
  StateReader,
} from './types'
import { compareIds, isoOf, isoOrNull } from './util'

type Json = Record<string, unknown>

const failureJson = (f: Failure | null): Json | null => (f ? { rule: f.rule, code: f.code } : null)

const exclusionJson = (e: Exclusion): Json => ({
  position: e.position,
  kind: e.kind,
  corporationId: e.corporationId,
  vsId: e.vsId,
  schemaId: e.schemaId,
  role: e.role,
  accreditationId: e.accreditationId,
})

export class Resolver {
  readonly cx: EvalCx
  readonly ev: Evaluator

  constructor(reader: StateReader, ctx: EvalContext, table?: CheckTable) {
    this.cx = new EvalCx(reader, ctx, table)
    this.ev = new Evaluator(this.cx)
  }

  // The trust of an entry's current identifier
  async trustedOf(vsId: string): Promise<boolean> {
    const entry = await this.cx.entry(vsId)
    return entry ? this.ev.trusted({ did: entry.currentVid, vsId }) : false
  }

  async namesOf(vsId: string): Promise<ResolvedNames> {
    const entry = await this.cx.entry(vsId)
    if (!entry) return { service_name: null, controller_name: null, controller_kind: null, trusted: null }
    return resolvedNamesOf(this.ev, { did: entry.currentVid, vsId })
  }

  // The credential results of d for an entry it matches: what TRQP needs
  async credentialsOf(did: string, vsId: string): Promise<CredentialsOfResult[]> {
    const pe = await this.ev.pair({ did, vsId })
    return (await this.ev.results(pe)).map((r) => ({
      id: r.local.cred.id,
      ...(r.presentedBy ? { presentedBy: r.presentedBy } : {}),
      schemaId: r.local.schema?.id ?? null,
      trusted: r.trusted,
      ...(r.failure ? { failure: { code: r.failure.code } } : {}),
    }))
  }

  async resolve(req: ResolveRequest): Promise<ResolveOutcome> {
    const { cx, ev } = this
    const T = cx.time
    const rows = await cx.rows(req.did)
    if (!rows.length) return { kind: 'not_found' }
    const entries = groupByEntry(lookup(rows, T))
    let chosen: EntryMatch | null
    if (req.vsId !== undefined) {
      chosen = entries.find((e) => e.vsId === req.vsId) ?? null
      if (!chosen) return { kind: 'bad_vs_id' }
    } else chosen = chooseEntry(entries)
    let ref: PairRef
    let corporationId: string
    if (chosen) {
      ref = { did: req.did, vsId: chosen.vsId }
      corporationId = chosen.corporationId
    } else {
      const last = lastHolder(rows) as NonNullable<ReturnType<typeof lastHolder>>
      ref = { did: req.did, vsId: last.vsId }
      corporationId = last.corporationId
    }
    const pe = await ev.pair(ref)
    const results = await ev.results(pe)
    const trusted = await ev.trusted(ref)

    const body: Json = { did: req.did, vsId: ref.vsId, corporationId }
    if (!chosen) body.match = null
    else if (chosen.role === 'FORMER') {
      body.match = 'FORMER'
      body.transitionUntil = isoOrNull(chosen.transitionUntil)
    }
    body.trusted = trusted
    body.evaluatedAtTime = isoOf(T)
    body.evaluatedAtBlock = String(cx.ctx.height)
    body.expiresAtTime = isoOrNull(pe.failure ? null : pe.expiresAt)
    body.failure = failureJson(pe.failure)
    body.credentials = await Promise.all(results.map((r) => this.credentialJson(r, req)))

    if (req.evidence) {
      const fetchedAt = pe.local.material?.didDocumentFetchedAtBlock
      body.evidence = {
        identifiers: lookup(rows, T)
          .sort((a, b) => compareIds(a.row.vsId, b.row.vsId) || a.row.acquiredHeight - b.row.acquiredHeight)
          .map((m) => ({
            vid: m.row.vid,
            vsId: m.row.vsId,
            corporationId: m.row.corporationId,
            currentVid: m.row.currentVid,
            match: m.role,
            acquiredAt: isoOf(m.row.acquiredAt),
            acquiredHeight: String(m.row.acquiredHeight),
            replacedAt: isoOrNull(m.row.replacedAt),
            replacedHeight: m.row.replacedHeight === null ? null : String(m.row.replacedHeight),
            transitionUntil: isoOrNull(m.row.transitionUntil),
          })),
        didDocumentFetchedAtBlock: fetchedAt === null || fetchedAt === undefined ? null : String(fetchedAt),
        didDocumentError: pe.local.material?.didDocumentError ?? this.unreachable(req.did),
        ecsWhitelist: [...cx.ctx.ecsWhitelist],
      }
    }
    if (req.issuerAuthorizations) {
      const list: Json[] = []
      for (const id of req.issuerAuthorizations.schemaIds) {
        const a = await issuerAuthorization(ev, pe, id)
        if (!a) continue
        const g = a.gfAcceptance
        list.push({
          schemaId: a.schemaId,
          ecosystemId: a.ecosystemId,
          credentialAnchoring: a.credentialAnchoring,
          authorized: a.authorized,
          issuerAccreditationId: a.issuerAccreditationId,
          gfAcceptance: g
            ? {
                at: isoOf(T),
                ecosystemId: g.ecosystemId,
                corporationId: g.corporationId,
                versionInForce: g.acceptance.versionInForce,
                acceptedVersion: g.acceptance.acceptedVersion,
                accepted: g.acceptance.outcome === 'accepted',
                inGrace: g.acceptance.outcome === 'in_grace',
                acceptanceDeadline: isoOrNull(g.acceptance.acceptanceDeadline),
                isController: g.acceptance.isController,
              }
            : null,
          exclusions: a.exclusions.map(exclusionJson),
          expiresAtTime: isoOrNull(a.expiresAtTime),
          failure: failureJson(a.failure),
        })
      }
      body.issuerAuthorizations = list
    }
    if (req.presentations) body.presentations = this.presentationsJson(pe)
    if (req.services) body.services = pe.local.material?.services ?? []
    return { kind: 'ok', body }
  }

  // A DID of another method than did:web has no DID Document to fetch
  private unreachable(did: string): 'UNREACHABLE' | null {
    return /^did:[a-z0-9]+:/i.test(did) && !/^did:web:/i.test(did) ? 'UNREACHABLE' : null
  }

  presentationsJson(pe: PairEval): Json[] {
    const m = pe.local.material
    if (!m) return []
    const ids = new Map(m.credentials.map((c) => [c.key, c.id]))
    return m.presentations.map((p) => ({
      presentedBy: pe.ref.did,
      serviceId: p.serviceId,
      endpoint: p.endpoint,
      fetched: p.fetched,
      signatureValid: p.signatureValid,
      credentialIds: p.credentialKeys.map((k) => ids.get(k) ?? null),
      error: p.error,
    }))
  }

  async credentialJson(r: CredResult, req: Pick<ResolveRequest, 'credentialClaims' | 'evidence'>): Promise<Json> {
    const l = r.local
    const out: Json = { id: l.cred.id }
    if (r.presentedBy) out.presentedBy = r.presentedBy
    out.schemaId = l.schema?.id ?? null
    out.ecosystemId = l.schema?.ecosystemId ?? null
    out.ecsKind = l.ecsKind
    const issuer: Json = { did: l.issuer.did, vsId: l.issuer.vsId }
    if (r.resolvesAsVs !== undefined) issuer.resolvesAsVs = r.resolvesAsVs
    if (l.issuer.role === 'FORMER') {
      issuer.match = 'FORMER'
      issuer.transitionUntil = isoOrNull(l.issuer.transitionUntil)
    }
    out.issuer = issuer
    if (l.subjectToPresenter?.role === 'FORMER') {
      out.subject = { match: 'FORMER', transitionUntil: isoOrNull(l.subjectToPresenter.transitionUntil) }
    }
    out.issuedAtTime = l.anchoring ? isoOf(l.anchoring.time) : null
    out.expiresAtTime = isoOrNull(l.expiresAt)
    out.trusted = r.trusted
    out.failure = failureJson(r.failure)
    if (req.credentialClaims) out.claims = l.cred.claims
    if (req.evidence) out.evidence = await this.credentialEvidence(r)
    return out
  }

  private async credentialEvidence(r: CredResult): Promise<Json> {
    const l = r.local
    const c = l.cred
    const material = await this.cx.material(l.presenter.did)
    const a = l.anchoring
    const revocable = l.schema?.credentialAnchoring === 'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST'
    const d = l.digestRow
    return {
      linkedVps: (material?.presentations ?? [])
        .filter((p) => p.credentialKeys.includes(c.key))
        .map((p) => ({ serviceId: p.serviceId, endpoint: p.endpoint })),
      format: l.schema?.credentialFormat ?? 'CREDENTIAL_FORMAT_W3C_JSONLD',
      credentialAnchoring: l.schema?.credentialAnchoring ?? null,
      subject:
        l.subject.did === null
          ? null
          : {
              did: l.subject.did,
              vsId: l.subject.vsId,
              corporationId: l.subject.corporationId,
              match: l.subject.role,
              transitionUntil: isoOrNull(l.subject.transitionUntil),
            },
      issuerCorporationId: l.issuer.corporationId,
      digest: l.digest,
      anchoring: a
        ? {
            txHash: a.txHash,
            height: String(a.height),
            time: isoOf(a.time),
            msgIndex: a.msgIndex,
            exchangeId: a.exchangeId ?? '',
            vsId: a.payerVsId,
            schemaId: a.schemaId,
            issuerAccreditationId: a.issuerAccreditationId,
            issuerVsId: a.issuerVsId,
            credentialValidUntil: isoOrNull(a.credentialValidUntil),
            duplicates: l.duplicates,
            validUntilMismatch: revocable && d ? d.expires !== c.validUntil : null,
          }
        : null,
      issuerAccreditationId: l.issuerAccreditationId,
      holderAccreditationId: l.holderAccreditationId,
      digestEntry: d
        ? {
            id: d.id,
            digest: d.digest,
            vsId: d.vsId,
            schemaId: d.schemaId,
            created: isoOf(d.createdAt),
            revoked: isoOrNull(d.revoked),
            expires: isoOrNull(d.expires),
            deleted: d.deleted,
            deletedAt: isoOrNull(d.deletedAt),
            endReason: d.endReason === 'EXPIRED' || d.endReason === 'GENESIS_REMOVED' ? d.endReason : null,
          }
        : null,
      exclusions: l.exclusions.map(exclusionJson),
      validFrom: isoOrNull(c.validFrom),
      validUntil: isoOrNull(c.validUntil),
    }
  }
}

export function createResolver(reader: StateReader, ctx: EvalContext): Resolver {
  return new Resolver(reader, ctx)
}

// One-shot forms
export const resolve = (reader: StateReader, ctx: EvalContext, req: ResolveRequest): Promise<ResolveOutcome> =>
  new Resolver(reader, ctx).resolve(req)

export const credentialsOf = (
  reader: StateReader,
  ctx: EvalContext,
  did: string,
  vsId: string
): Promise<CredentialsOfResult[]> => new Resolver(reader, ctx).credentialsOf(did, vsId)
