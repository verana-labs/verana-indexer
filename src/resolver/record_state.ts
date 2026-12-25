import type { Db } from '../core/types'
import { toRowNumber } from '../core/types'
import type { CheckId } from './eval/check_table'
import { EvalCx } from './eval/context'
import { type Check, evalCredential, PUBLIC_MODE } from './eval/credential'
import type { CredentialRow } from './eval/types'
import { DbMaterialStore } from './material/db_store'
import type { CheckOutcome, CredentialRecord, RecordState, UnlistedOutcome } from './material/evaluate'
import { schemaIdOfRef } from './material/vtjsc'
import { openState } from './state'

type Row = Record<string, unknown>

// The evaluation's view of a credential record
function rowOf(c: CredentialRecord): CredentialRow {
  const p = c.proof
  const keys = (p?.used ?? []).map((u) => ({ verificationMethod: u.verificationMethod, digestSri: u.digestSri }))
  return {
    key: c.identity,
    id: c.id,
    container: c.format,
    issuerDid: c.issuerDid,
    subjectId: c.subjectId,
    vtjscUrl: c.vtjscUrl,
    validFrom: c.validFromNs,
    validUntil: c.validUntilNs,
    datesValid: c.datesValid,
    validUntilRest: c.validUntilRest,
    claims: c.claims ?? {},
    document: c.document,
    digests:
      c.digestSha384 === null || c.digestSha512 === null ? null : { sha384: c.digestSha384, sha512: c.digestSha512 },
    proof: {
      ok: p === null ? null : p.valid,
      error: p === null || p.valid ? null : p.code,
      verificationMethod: keys[0]?.verificationMethod ?? null,
      digestSri: keys[0]?.digestSri ?? null,
      keys,
    },
    vtjscSchemaId: c.vtjscSchemaId === null ? null : String(c.vtjscSchemaId),
    unlisted: null,
  }
}

const outcome = (c: Check | undefined): CheckOutcome => ({
  code: c && !c.pass ? (c.code ?? null) : null,
  rule: c && !c.pass ? (c.rule ?? null) : null,
  unknown: c?.unknown === true,
})

// The indexed state at the block of a re-evaluation, as a re-evaluation of a DID reads it
export function dbRecordState(db: Db, height: number): RecordState {
  const store = new DbMaterialStore(db)
  let vprId: Promise<string> | null = null
  const vpr = (): Promise<string> => {
    vprId ??= Promise.resolve(db('indexer_state').where('id', 1).first('vpr_id')).then(
      (r) => ((r as Row | undefined)?.vpr_id as string | null) ?? ''
    )
    return vprId
  }
  return {
    async namedSchema(url) {
      const record = await store.vtjscRecordAt(url, height)
      return record?.resolves ? schemaIdOfRef(record.vprRef, await vpr()) : null
    },

    async listed(url) {
      const record = await store.vtjscRecordAt(url, height)
      if (!record || record.vprSchemaId === null) return false
      const schema = (await db('credential_schema_v')
        .where('entry_id', String(record.vprSchemaId))
        .where('valid_from', '<=', String(height))
        .where((q) => q.whereNull('valid_to').orWhere('valid_to', '>', String(height)))
        .first('ecosystem_id')) as Row | undefined
      const from = schema ? record.listedFrom[String(schema.ecosystem_id)] : undefined
      return from !== undefined && toRowNumber(from as number) <= height
    },

    async unlisted(did, credential): Promise<UnlistedOutcome> {
      const { reader, context } = await openState(db, height, { beyondProcessed: true })
      const cx = new EvalCx(reader, context)
      const local = await evalCredential(cx, rowOf(credential), { did, vsId: '0' })
      const check = (id: CheckId): Check | undefined => local.checks[local.order.indexOf(id)]
      return {
        schemaId: local.schema?.id ?? null,
        ecosystemId: local.schema?.ecosystemId ?? null,
        ecsKind: local.ecsKind,
        public: local.schema?.presentationMode === PUBLIC_MODE,
        schema: outcome(check('schema')),
        conformance: outcome(check('conformance')),
        vtjscSigner: outcome(check('vtjscSigner')),
      }
    },
  }
}
