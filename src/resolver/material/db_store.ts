import { Buffer } from 'node:buffer'
import type { Knex } from 'knex'
import { cleanText } from '../../core/encode'
import { blockTimeNs } from '../../core/store/block_time'
import type { Db } from '../../core/types'
import { toRowNumber } from '../../core/types'
import type { FetchErrorCode } from '../fetch/transport'
import { insertRows } from '../insert_rows'
import { writePresentedIndex } from '../presented_index'
import { text } from '../values'
import { documentUrl } from './did_web'
import {
  type ArtifactRef,
  type CredentialRecord,
  type DidEvaluation,
  type PresentationRecord,
  type ProofOutcome,
  reverseIndexRows,
  type VtjscRecord,
} from './evaluate'
import type { MaterialStore } from './store'
import { EMPTY_STATE, type FetchedCopy, type FetchRecord, type ResourceKind, type ResourceState } from './types'

type Row = Record<string, unknown>

const INT8_MAX = 9223372036854775807n
const INT8_MIN = -9223372036854775808n
const CHUNK = 500
// Bytes of bodies one statement carries
export const STATEMENT_BYTES = 16 * 1024 * 1024

const num = (v: unknown): number | null => (v === null || v === undefined ? null : toRowNumber(v as string | number))
const json = (v: unknown): unknown => (typeof v === 'string' ? JSON.parse(v) : v)
// Nanosecond dates beyond int8 are kept clamped in the column; `detail` holds the exact value
const ns = (v: bigint | null): string | null =>
  v === null ? null : (v > INT8_MAX ? INT8_MAX : v < INT8_MIN ? INT8_MIN : v).toString()

// Rows of a URL: the digest column is what the index holds, the URL is compared as well
const forUrl = (q: Knex.QueryBuilder, url: string, alias?: string): Knex.QueryBuilder => {
  const column = alias ? `${alias}.url` : 'url'
  return q.whereRaw(`${column}_digest = resolver_digest(?)`, [url]).where(column, url)
}

const methodOf = (did: string): DidEvaluation['method'] => {
  const status = documentUrl(did).status
  return status === 'URL' ? 'WEB' : status === 'NOT_A_DID' ? 'NOT_A_DID' : 'UNSUPPORTED'
}

const proofColumns = (p: ProofOutcome | null) => ({
  proof_valid: p === null ? null : p.valid,
  proof_error: p === null || p.valid ? null : p.code,
  proof_method: p?.used[0]?.verificationMethod ?? null,
  proof_key: p?.used[0]?.digestSri ?? null,
  proof_keys:
    p?.valid && p.used.length > 0
      ? JSON.stringify(
          p.used.map((u) => ({
            verificationMethod: u.verificationMethod,
            digestSri: u.digestSri,
            expires: u.expires,
            revoked: u.revoked,
          }))
        )
      : null,
})

// The material store over the tables of the resolver migration. `db` is a transaction in the commit of phase 2.
export class DbMaterialStore implements MaterialStore {
  constructor(private readonly db: Db) {}

  blockTimeNs(height: number): Promise<bigint | null> {
    return blockTimeNs(this.db, height)
  }

  async resourceStateAt(url: string, kind: ResourceKind, height: number, from = 0): Promise<ResourceState> {
    const copyRow = (await forUrl(
      this.db('resolver_artifact as a').join('resolver_blob as b', 'b.sha256', 'a.blob_sha256'),
      url,
      'a'
    )
      .where('a.kind', kind)
      .where('a.fetched_height', '>=', String(from))
      .where('a.fetched_height', '<=', String(height))
      .orderBy('a.fetched_height', 'desc')
      .first('a.kind', 'a.fetched_height', 'a.final_url', 'a.content_type', 'a.blob_sha256', 'b.bytes')) as
      | Row
      | undefined
    const copyHeight = copyRow ? toRowNumber(copyRow.fetched_height as string) : from - 1
    const failures = (await forUrl(this.db('resolver_artifact'), url)
      .where('kind', kind)
      .where('fetched_height', '>', String(copyHeight))
      .where('fetched_height', '<=', String(height))
      .whereNotNull('error')
      .orderBy('fetched_height', 'desc')
      .select('error', 'fetched_height')) as { error: string; fetched_height: string }[]
    if (!copyRow && failures.length === 0) return EMPTY_STATE
    const copy: FetchedCopy | null = copyRow
      ? {
          ok: true,
          url,
          kind,
          height: copyHeight,
          finalUrl: (copyRow.final_url as string | null) ?? url,
          contentType: text(copyRow.content_type),
          bytes: Buffer.from(copyRow.bytes as Buffer),
          sha256: copyRow.blob_sha256 as string,
        }
      : null
    return {
      copy,
      failuresSince: failures.length,
      lastError: failures.length === 0 ? null : (failures[0].error as FetchErrorCode),
      lastFailureHeight: failures.length === 0 ? null : toRowNumber(failures[0].fetched_height),
    }
  }

  async presentationFloor(did: string, url: string, height: number): Promise<number | null> {
    const row = (await forUrl(this.db('resolver_presentation_drop').where({ did }), url)
      .where('from_height', '<=', String(height))
      .max('from_height as from_height')
      .first()) as Row | undefined
    return num(row?.from_height)
  }

  async mismatchesOf(did: string, url: string, height: number): Promise<number[]> {
    const rows = (await forUrl(this.db('resolver_did_mismatch').where({ did }), url)
      .where('height', '<=', String(height))
      .orderBy('height')
      .select('height')) as Row[]
    return rows.map((r) => toRowNumber(r.height as string))
  }

  async saveMismatches(height: number, rows: readonly { did: string; url: string }[]): Promise<void> {
    for (let at = 0; at < rows.length; at += CHUNK)
      await this.db('resolver_did_mismatch')
        .insert(rows.slice(at, at + CHUNK).map((r) => ({ url: r.url, did: r.did, height: String(height) })))
        .onConflict(['url_digest', 'did', 'height'])
        .ignore()
  }

  async saveDroppedPresentations(height: number, did: string, urls: readonly string[]): Promise<void> {
    await this.db('resolver_presentation_drop')
      .where({ did, from_height: String(height) })
      .delete()
    await insertRows(
      this.db,
      'resolver_presentation_drop',
      urls.map((url) => ({ url, did, from_height: String(height) }))
    )
  }

  // `replace`: a fetch of the same URL at the same block is overwritten, for a wave run again after a crash
  async saveFetches(records: readonly FetchRecord[], replace = false): Promise<void> {
    for (let at = 0; at < records.length; ) {
      let end = at
      let bytes = 0
      while (end < records.length && end - at < CHUNK) {
        const r = records[end]
        const size = r.ok ? r.bytes.length : 0
        if (end > at && bytes + size > STATEMENT_BYTES) break
        bytes += size
        end++
      }
      const part = records.slice(at, end)
      at = end
      const blobs = new Map<string, { sha256: string; bytes: Buffer; size: number }>()
      for (const r of part) if (r.ok) blobs.set(r.sha256, { sha256: r.sha256, bytes: r.bytes, size: r.bytes.length })
      if (blobs.size > 0)
        await this.db('resolver_blob')
          .insert([...blobs.values()])
          .onConflict('sha256')
          .ignore()
      const insert = this.db('resolver_artifact').insert(
        part.map((r) => ({
          url: r.url,
          kind: r.kind,
          fetched_height: String(r.height),
          final_url: r.ok ? r.finalUrl : null,
          content_type: r.ok ? r.contentType : null,
          blob_sha256: r.ok ? r.sha256 : null,
          error: r.ok ? null : r.error,
        }))
      )
      await (replace ? insert.onConflict(['url_digest', 'kind', 'fetched_height']).merge() : insert)
    }
  }

  private async artifactId(
    ref: { url: string; fetchedHeight: number | null } | null,
    kind: ResourceKind
  ): Promise<string | null> {
    if (ref === null || ref.fetchedHeight === null) return null
    const row = (await forUrl(this.db('resolver_artifact'), ref.url)
      .where({ kind, fetched_height: String(ref.fetchedHeight) })
      .first('id')) as Row | undefined
    return row ? String(row.id) : null
  }

  async evaluationAt(did: string, height: number): Promise<DidEvaluation | null> {
    const row = (await this.db('did_evaluation_v as e')
      .leftJoin('resolver_artifact as a', 'a.id', 'e.did_document_artifact_id')
      .where('e.did', did)
      .where('e.valid_from', '<=', String(height))
      .where((q) => q.whereNull('e.valid_to').orWhere('e.valid_to', '>', String(height)))
      .orderBy('e.valid_from', 'desc')
      .first(
        'e.valid_from',
        'e.did_document_fetched_height',
        'e.did_document_error',
        'e.services',
        'a.blob_sha256 as document_sha256'
      )) as Row | undefined
    if (!row) return null
    const from = String(row.valid_from)
    const mapped = documentUrl(did)
    const [vps, creds] = await Promise.all([
      this.db('did_linked_vp').where({ did, eval_from: from }).orderBy('ord'),
      this.db('did_credential').where({ did, eval_from: from }).orderBy('ord'),
    ])
    return {
      did,
      method: methodOf(did),
      didDocument: {
        url: mapped.status === 'URL' ? mapped.url : null,
        fetchedHeight: num(row.did_document_fetched_height),
        sha256: text(row.document_sha256),
        error: text(row.did_document_error) as FetchErrorCode | null,
      },
      services: json(row.services) as DidEvaluation['services'],
      presentations: (vps as Row[]).map(presentationOf),
      credentials: (creds as Row[]).map(credentialOf),
    }
  }

  async saveEvaluation(height: number, evaluation: DidEvaluation): Promise<void> {
    const did = evaluation.did
    const h = String(height)
    for (const table of ['resolver_digest_did', 'resolver_vtjsc_did', 'resolver_issuer_did'])
      await this.db(table).where({ did, eval_from: h }).delete()
    await this.db('did_evaluation_v').where({ did, valid_from: h }).delete()
    await this.db('did_evaluation_v')
      .where({ did })
      .whereNull('valid_to')
      .where('valid_from', '<', h)
      .update({ valid_to: h })
    const d = evaluation.didDocument
    await this.db('did_evaluation_v').insert({
      did,
      valid_from: h,
      valid_to: null,
      did_document_fetched_height: d.fetchedHeight === null ? null : String(d.fetchedHeight),
      did_document_artifact_id:
        d.url === null ? null : await this.artifactId({ url: d.url, fetchedHeight: d.fetchedHeight }, 'DID_DOCUMENT'),
      did_document_error: d.error,
      services: JSON.stringify(evaluation.services),
    })
    if (evaluation.presentations.length > 0) {
      const rows = []
      for (const p of evaluation.presentations)
        rows.push({
          did,
          eval_from: h,
          ord: p.ord,
          service_id: p.serviceId,
          endpoint: p.endpoint,
          artifact_id: await this.artifactId(
            p.artifact ? { url: p.artifact.url, fetchedHeight: p.artifact.fetchedHeight } : null,
            'LINKED_VP'
          ),
          fetched: p.fetched,
          signature_valid: p.signatureValid,
          error: p.error,
          detail: JSON.stringify({
            signature: p.signature,
            proofKeys: p.proofKeys,
            artifact: p.artifact,
            fetchedAtBlock: p.fetchedAtBlock,
            fetchedAtTime: p.fetchedAtTime?.toString() ?? null,
            credentialIds: p.credentialIds,
            credentialIdentities: p.credentialIdentities,
            notYetValid: p.notYetValid.map((n) => ({
              id: n.id,
              digestSri: n.digestSri,
              validFromNs: n.validFromNs.toString(),
              vtjscUrl: n.vtjscUrl,
            })),
          }),
        })
      await insertRows(this.db, 'did_linked_vp', rows)
    }
    const credentials = evaluation.credentials
    for (let at = 0; at < credentials.length; at += CHUNK) {
      await this.db('did_credential').insert(
        credentials.slice(at, at + CHUNK).map((c, i) => ({
          did,
          eval_from: h,
          ord: at + i,
          identity_sha256: c.identity,
          credential_id: c.id,
          format: c.format,
          issuer_did: c.issuerDid,
          subject_id: c.subjectId,
          vtjsc_url: c.vtjscUrl,
          valid_from_ns: ns(c.validFromNs),
          valid_until_ns: ns(c.validUntilNs),
          claims: c.claims === null ? null : JSON.stringify(c.claims),
          digest_sha384: c.digestSha384,
          digest_sha512: c.digestSha512,
          linked_vp_ords: c.presentations,
          vtjsc_schema_id: c.vtjscSchemaId === null ? null : String(c.vtjscSchemaId),
          unlisted: c.unlisted === null ? null : JSON.stringify(c.unlisted),
          ...proofColumns(c.proof),
          detail: JSON.stringify({
            digestSri: c.digestSri,
            datesValid: c.datesValid,
            validFrom: c.validFrom,
            validUntil: c.validUntil,
            validFromNs: c.validFromNs?.toString() ?? null,
            validUntilNs: c.validUntilNs?.toString() ?? null,
            validFromRest: c.validFromRest,
            validUntilRest: c.validUntilRest,
            proof: c.proof,
            document: c.document,
          }),
        }))
      )
    }
    const rows = reverseIndexRows(evaluation)
    const digests = new Map(rows.digests.map((r) => [`${r.algorithm}/${r.digest}`, r]))
    await insertRows(
      this.db,
      'resolver_digest_did',
      [...digests.values()].map((r) => ({ digest: r.digest, algorithm: r.algorithm, did, eval_from: h }))
    )
    await insertRows(
      this.db,
      'resolver_vtjsc_did',
      rows.vtjscUrls.map((url) => ({ url, did, eval_from: h }))
    )
    await insertRows(
      this.db,
      'resolver_issuer_did',
      rows.issuerDids.map((issuer_did) => ({ issuer_did: cleanText(issuer_did), did, eval_from: h }))
    )
    await writePresentedIndex(this.db, height, evaluation)
  }

  async vtjscRecordAt(url: string, height: number): Promise<VtjscRecord | null> {
    const row = (await forUrl(
      this.db('vtjsc_record_v as r').leftJoin('resolver_artifact as a', 'a.id', 'r.artifact_id'),
      url,
      'r'
    )
      .where('r.valid_from', '<=', String(height))
      .where((q) => q.whereNull('r.valid_to').orWhere('r.valid_to', '>', String(height)))
      .orderBy('r.valid_from', 'desc')
      .first('r.*', 'a.fetched_height as artifact_height', 'a.blob_sha256 as artifact_sha256')) as Row | undefined
    if (!row) return null
    return {
      url,
      fetchedHeight: num(row.artifact_height),
      sha256: text(row.artifact_sha256),
      error: text(row.error) as FetchErrorCode | null,
      resolves: row.resolves as boolean,
      signerDid: text(row.signer_did),
      vprRef: text(row.vpr_ref),
      vprSchemaId: num(row.vpr_schema_id),
      listedFrom: json(row.listed_from) as VtjscRecord['listedFrom'],
      digestSri: text(row.digest_sri),
      proof: ((json(row.detail) as { proof?: ProofOutcome | null }).proof ?? null) as ProofOutcome | null,
    }
  }

  async saveVtjscRecord(height: number, record: VtjscRecord): Promise<void> {
    const h = String(height)
    await forUrl(this.db('vtjsc_record_v'), record.url).where({ valid_from: h }).delete()
    await forUrl(this.db('vtjsc_record_v'), record.url)
      .whereNull('valid_to')
      .where('valid_from', '<', h)
      .update({ valid_to: h })
    await this.db('vtjsc_record_v').insert({
      url: record.url,
      valid_from: h,
      valid_to: null,
      artifact_id: await this.artifactId({ url: record.url, fetchedHeight: record.fetchedHeight }, 'VTJSC'),
      resolves: record.resolves,
      error: record.error,
      vpr_ref: record.vprRef,
      vpr_schema_id: record.vprSchemaId === null ? null : String(record.vprSchemaId),
      listed_from: JSON.stringify(record.listedFrom),
      digest_sri: record.digestSri,
      signer_did: record.signerDid,
      ...proofColumns(record.proof),
      detail: JSON.stringify({ proof: record.proof }),
    })
  }
}

function presentationOf(r: Row): PresentationRecord {
  const d = json(r.detail) as {
    signature: PresentationRecord['signature']
    artifact: ArtifactRef | null
    fetchedAtBlock: number | null
    fetchedAtTime: string | null
    credentialIds: (string | null)[]
    credentialIdentities: string[]
    notYetValid: { id: string | null; digestSri: string; validFromNs: string; vtjscUrl: string | null }[]
    proofKeys?: PresentationRecord['proofKeys']
  }
  return {
    ord: r.ord as number,
    serviceId: r.service_id as string,
    endpoint: r.endpoint as string,
    fetched: r.fetched as boolean,
    error: text(r.error) as FetchErrorCode | null,
    signatureValid: (r.signature_valid as boolean | null) ?? null,
    signature: d.signature,
    proofKeys: d.proofKeys ?? null,
    artifact: d.artifact,
    fetchedAtBlock: d.fetchedAtBlock,
    fetchedAtTime: d.fetchedAtTime === null ? null : BigInt(d.fetchedAtTime),
    credentialIds: d.credentialIds,
    credentialIdentities: d.credentialIdentities,
    notYetValid: d.notYetValid.map((n) => ({
      id: n.id,
      digestSri: n.digestSri,
      validFromNs: BigInt(n.validFromNs),
      vtjscUrl: n.vtjscUrl,
    })),
  }
}

function credentialOf(r: Row): CredentialRecord {
  const d = json(r.detail) as {
    digestSri: string
    datesValid: boolean
    validFrom: string | null
    validUntil: string | null
    validFromNs: string | null
    validUntilNs: string | null
    validFromRest: boolean
    validUntilRest: boolean
    proof: ProofOutcome | null
    document?: Record<string, unknown> | null
  }
  return {
    identity: r.identity_sha256 as string,
    format: r.format as CredentialRecord['format'],
    id: text(r.credential_id),
    issuerDid: text(r.issuer_did),
    subjectId: text(r.subject_id),
    vtjscUrl: text(r.vtjsc_url),
    validFrom: d.validFrom,
    validUntil: d.validUntil,
    validFromNs: d.validFromNs === null ? null : BigInt(d.validFromNs),
    validUntilNs: d.validUntilNs === null ? null : BigInt(d.validUntilNs),
    validFromRest: d.validFromRest,
    validUntilRest: d.validUntilRest,
    datesValid: d.datesValid,
    claims: json(r.claims) as Record<string, unknown> | null,
    document: d.document ?? null,
    digestSri: d.digestSri,
    digestSha384: text(r.digest_sha384),
    digestSha512: text(r.digest_sha512),
    presentations: r.linked_vp_ords as number[],
    proof: d.proof,
    vtjscSchemaId: num(r.vtjsc_schema_id),
    unlisted: json(r.unlisted) as CredentialRecord['unlisted'],
  }
}
