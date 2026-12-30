// The evaluation of pairs (DID, entry): qualification of the DID (VS-REQ-1 to 4), the relied-on credentials and trust
// as reachability over the issuers relied on.
import type { EvalCx } from './context'
import { type CredLocal, evalCredential } from './credential'
import type { CredentialRow, DidMaterial, Failure, FailureCode, Ns, PairRef } from './types'
import { distinctBy, earliest, isDid, keysEnd, methodListed, pairKey, signedAt } from './util'

export interface LocalCreds {
  ref: PairRef
  corporationId: string | null
  material: DidMaterial | null
  notDid: boolean
  // a DID Document is in force
  inForce: boolean
  creds: CredLocal[]
}

export interface PairEval {
  ref: PairRef
  corporationId: string | null
  local: LocalCreds
  failure: Failure | null
  // the relied-on credentials
  sc: CredLocal | null
  idc: CredLocal | null
  // the DID that presents the identity credential under VS-REQ-4
  idcPresentedBy: string | null
  // A's identity credentials counted, however many, once step 3 reaches A (not under CORPORATION_MISMATCH)
  aIdentity: { did: string; creds: CredLocal[] } | null
  localOk: boolean
  // issuers the trust of the pair relies on
  edges: PairRef[]
  expiresAt: Ns | null
}

export interface CredResult {
  local: CredLocal
  presentedBy: string | null
  failure: Failure | null
  trusted: boolean | null
  // absent on a self-issued Service credential and identity credential of the presenting DID
  resolvesAsVs: boolean | undefined
}

const fail = (rule: string, code: FailureCode): Failure => ({ rule, code })
const isIdentity = (c: CredLocal) => c.ecsKind === 'ORGANIZATION' || c.ecsKind === 'PERSONA'

export class Evaluator {
  private readonly locals = new Map<string, Promise<LocalCreds>>()
  private readonly pairs = new Map<string, Promise<PairEval>>()
  private readonly verdicts = new Map<string, boolean>()
  private readonly finals = new Map<CredLocal, Promise<CredResult>>()

  constructor(readonly cx: EvalCx) {}

  localCreds(ref: PairRef): Promise<LocalCreds> {
    const key = pairKey(ref)
    let p = this.locals.get(key)
    if (!p) {
      p = this.loadLocal(ref)
      this.locals.set(key, p)
    }
    return p
  }

  private async loadLocal(ref: PairRef): Promise<LocalCreds> {
    const entry = await this.cx.entry(ref.vsId)
    const base = { ref, corporationId: entry?.corporationId ?? null }
    if (!isDid(ref.did)) return { ...base, material: null, notDid: true, inForce: false, creds: [] }
    const material = await this.cx.material(ref.did)
    if (!methodListed(ref.did) || !material || material.didDocumentFetchedAtBlock === null) {
      return { ...base, material, notDid: false, inForce: false, creds: [] }
    }
    const byKey = new Map<string, CredentialRow>(material.credentials.map((c) => [c.key, c]))
    const signed = material.presentations.filter((p) => p.fetched && p.signatureValid === true)
    // a presentation past the end of one of its keys is disregarded
    const keys = signed.filter((p) => signedAt(p, this.cx.time)).flatMap((p) => p.credentialKeys)
    const rows = distinctBy(
      keys.flatMap((k) => byKey.get(k) ?? []),
      (c) => c.key
    )
    // the latest end among the presentations that carry a credential; none when one of them has none
    const until = new Map<string, Ns | null>()
    for (const p of signed) {
      const end = keysEnd(p.proofKeys ?? [])
      for (const k of p.credentialKeys) {
        const seen = until.get(k)
        if (seen === undefined || end === null || (seen !== null && end > seen)) until.set(k, end)
      }
    }
    const creds = await Promise.all(rows.map((c) => evalCredential(this.cx, c, ref, until.get(c.key) ?? null)))
    return { ...base, material, notDid: false, inForce: true, creds }
  }

  pair(ref: PairRef): Promise<PairEval> {
    const key = pairKey(ref)
    let p = this.pairs.get(key)
    if (!p) {
      p = this.loadPair(ref)
      this.pairs.set(key, p)
    }
    return p
  }

  private async loadPair(ref: PairRef): Promise<PairEval> {
    const local = await this.localCreds(ref)
    const out: PairEval = {
      ref,
      corporationId: local.corporationId,
      local,
      failure: null,
      sc: null,
      idc: null,
      idcPresentedBy: null,
      aIdentity: null,
      localOk: false,
      edges: [],
      expiresAt: null,
    }
    if (local.notDid) {
      out.failure = fail('VS-REQ-1', 'NOT_A_DID')
      return out
    }
    if (!methodListed(ref.did)) {
      out.failure = fail('VS-REQ-1', 'DID_METHOD_NOT_ALLOWED')
      return out
    }
    if (!local.inForce) {
      out.failure = fail('VS-REQ-1', 'DID_DOCUMENT_NOT_FETCHED')
      return out
    }
    const counted = local.creds.filter((c) => c.counted)
    const services = counted.filter((c) => c.ecsKind === 'SERVICE')
    if (services.length === 0) {
      out.failure = fail('VS-REQ-2', 'SERVICE_CREDENTIAL_MISSING')
      return out
    }
    if (services.length > 1) {
      out.failure = fail('VS-REQ-2', 'SERVICE_CREDENTIAL_NOT_UNIQUE')
      return out
    }
    const sc = services[0]
    out.sc = sc
    const own = counted.filter(isIdentity)
    if (sc.selfIssued) {
      if (own.length === 0) out.failure = fail('VS-REQ-3', 'IDENTITY_CREDENTIAL_MISSING')
      else if (own.length > 1) out.failure = fail('VS-REQ-3', 'IDENTITY_CREDENTIAL_NOT_UNIQUE')
      else out.idc = own[0]
    } else {
      const x = sc.issuer.vsId
      if (x === null || sc.issuer.corporationId !== local.corporationId) {
        out.failure = fail('VS-REQ-4', 'CORPORATION_MISMATCH')
        out.sc = null
      } else {
        const xEntry = await this.cx.entry(x)
        const a = xEntry ? await this.localCreds({ did: xEntry.currentVid, vsId: x }) : null
        const theirs = a ? a.creds.filter((c) => c.counted && isIdentity(c)) : []
        if (a) out.aIdentity = { did: a.ref.did, creds: theirs }
        if (!a?.inForce || theirs.length === 0) out.failure = fail('VS-REQ-4', 'IDENTITY_CREDENTIAL_MISSING')
        else if (theirs.length > 1) out.failure = fail('VS-REQ-4', 'IDENTITY_CREDENTIAL_NOT_UNIQUE')
        else if (own.length > 0) out.failure = fail('VS-REQ-4', 'IDENTITY_CREDENTIAL_NOT_ALLOWED')
        else {
          out.idc = theirs[0]
          out.idcPresentedBy = a.ref.did
        }
      }
    }
    if (out.failure) return out
    const relied = [out.sc, out.idc].filter((c): c is CredLocal => c !== null)
    out.localOk = relied.length === 2 && relied.every((c) => c.passes)
    for (const c of relied) {
      const edge = await this.issuerPair(c)
      if (edge) out.edges.push(edge)
    }
    out.expiresAt = earliest(relied.map((c) => c.expiresAt))
    return out
  }

  // The pair whose trust check 11 reads: none for an exempt credential or an issuer that matches no entry
  private async issuerPair(c: CredLocal): Promise<PairRef | null> {
    if (c.exempt || c.issuer.vsId === null || c.issuerEntries.has(c.presenter.vsId)) return null
    const entry = await this.cx.entry(c.issuer.vsId)
    return entry ? { did: entry.currentVid, vsId: c.issuer.vsId } : null
  }

  // d is trusted when every pair of R(d) has no failure and both relied-on credentials pass checks 1 to 10
  async trusted(root: PairRef): Promise<boolean> {
    const known = this.verdicts.get(pairKey(root))
    if (known !== undefined) return known
    const seen = new Map<string, PairRef>()
    const stack: PairRef[] = [root]
    let good = true
    while (stack.length && good) {
      const p = stack.pop() as PairRef
      const k = pairKey(p)
      if (seen.has(k)) continue
      seen.set(k, p)
      const pe = await this.pair(p)
      if (!pe.localOk) good = false
      else stack.push(...pe.edges)
    }
    if (good) for (const k of seen.keys()) this.verdicts.set(k, true)
    else this.verdicts.set(pairKey(root), false)
    return good
  }

  // The result of a credential with check 11
  result(cl: CredLocal): Promise<CredResult> {
    let p = this.finals.get(cl)
    if (!p) {
      p = this.loadResult(cl)
      this.finals.set(cl, p)
    }
    return p
  }

  private async loadResult(cl: CredLocal): Promise<CredResult> {
    if (cl.notChecked) {
      return { local: cl, presentedBy: null, failure: cl.failure, trusted: false, resolvesAsVs: false }
    }
    let resolvesAsVs: boolean | undefined
    if (cl.exempt) resolvesAsVs = undefined
    else if (cl.issuer.vsId === null) resolvesAsVs = false
    else if (cl.issuerEntries.has(cl.presenter.vsId)) resolvesAsVs = await this.trusted(cl.presenter)
    else {
      const entry = await this.cx.entry(cl.issuer.vsId)
      resolvesAsVs = entry ? await this.trusted({ did: entry.currentVid, vsId: cl.issuer.vsId }) : false
    }
    const failure = cl.failure ?? (resolvesAsVs === false ? fail('TR-6', 'ISSUER_NOT_VS') : null)
    const trusted = failure === null ? true : cl.failure !== null && cl.unknown ? null : false
    return { local: cl, presentedBy: null, failure, trusted, resolvesAsVs }
  }

  // The results of the credentials a pair shows: its own, then every identity credential counted for the issuer of its
  // Service credential, each presented by that issuer
  async results(pe: PairEval): Promise<CredResult[]> {
    const out = await Promise.all(pe.local.creds.map((c) => this.result(c)))
    for (const c of pe.aIdentity?.creds ?? []) {
      out.push({ ...(await this.result(c)), presentedBy: pe.aIdentity?.did ?? null })
    }
    return out
  }
}
