import { cleanText } from '../../core/encode'
import { chunked, pgArray } from '../../core/pg_array'
import { VersionStore } from '../../core/store/store'
import { type Db, toNs, toRowNumber } from '../../core/types'
import { StateReads } from '../../modules/ac/derived'
import { barredJoinsSql, entryExcludedSql } from '../../modules/ac/state_rules'
import { jsonSchemasOf } from '../../modules/cs/json_store'
import { type EcosystemVsRow, vsRowsOf } from '../../modules/ec/vs_history'
import { checkAcceptance } from '../../modules/gf/acceptance_rows'
import { barredSql } from '../../modules/td/barred'
import { participationKey } from '../../modules/td/participation'
import { seenAt, vidRowOf } from '../../modules/vs/vid_history'
import { conformanceKey, conformancesOf } from '../conformance_store'
import type {
  AcceptanceRow,
  AccreditationRole,
  AccreditationRow,
  AnchoringRow,
  CredentialRow,
  DidMaterial,
  DigestRow,
  EcosystemMove,
  EcosystemRow,
  EntryRow,
  FetchError,
  IdentifierRow,
  PresentationRow,
  ProofKey,
  ProofOutcome,
  SchemaRow,
  ServiceEntry,
  StateReader,
  VtjscListing,
  VtjscRow,
} from '../eval/types'
import { usedKeys } from '../eval/util'
import type { UnlistedOutcome } from '../material/evaluate'
import { ns, text } from '../values'
import { didKeysOf } from './did_keys'
import { ecosystemMatchOf, ecosystemsOfEntries } from './ecosystem_match'
import { inForce, inForceSql, Loader, type StatePoint } from './loader'

type Row = Record<string, unknown>

const idText = (v: unknown): string => String(v)

// A stored list of verification methods; null when there is none
const keyList = (raw: unknown): ProofKey[] | null => (Array.isArray(raw) ? (raw as ProofKey[]) : null)

// The proof columns of a stored credential or VTJSC record
function proofOf(r: Row): ProofOutcome {
  const keys = keyList(typeof r.proof_keys === 'string' ? JSON.parse(r.proof_keys) : r.proof_keys)
  return {
    ok: r.proof_valid === null || r.proof_valid === undefined ? null : r.proof_valid === true,
    error: text(r.proof_error),
    verificationMethod: text(r.proof_method),
    digestSri: text(r.proof_key),
    ...(keys ? { keys } : {}),
  }
}

// The `listed_from` column: ecosystem id to block
function listedFromOf(v: unknown): Record<string, number> {
  const raw = (typeof v === 'string' ? JSON.parse(v) : v) as Record<string, number | string> | null
  return Object.fromEntries(Object.entries(raw ?? {}).map(([k, h]) => [k, Number(h)]))
}

// One reconciled participation of the chain state at the block
export interface ParticipationSummaryRow {
  vsId: string
  schemaId: string
  role: AccreditationRole
  tu: string
  fiatCost: string
  unrepaidSlash: string
  unrepaidFiat: string
  slashCount: number
  excluded: boolean
  barred: boolean
  accreditationIds: string[]
  deleted: boolean
  endReason: string | null
}

export interface DepositSummaryRow {
  corporationId: string
  tu: string
  fiatCost: string
  unrepaidSlash: string
  unrepaidFiat: string
  slashCount: number
  excluded: boolean
  barred: boolean
}

// The chain state at one block H and the off-chain material in force there, read from SQL. Reads of one turn of the
// event loop go to one statement; nothing is cached across requests, so one reader serves one request.
export class SqlStateReader implements StateReader {
  private readonly reads: StateReads
  private readonly store = new VersionStore()
  private readonly height: string

  // `reads`: the request's own, so that the entries it renders and the ones evaluated are read once
  constructor(
    readonly db: Db,
    readonly point: StatePoint,
    reads?: StateReads
  ) {
    this.height = String(point.height)
    this.reads = reads ?? new StateReads(db, { height: point.height, timeNs: point.timeNs, head: point.head })
  }

  // services (entries) ----------------------------------------------------------------------------------------------

  private readonly services = new Loader<{ corporationId: string; vid: string } | null>(
    async (keys) => {
      const rows = (await inForce(
        this.db('verifiable_service_v').whereRaw('entry_id = ANY(?::int8[])', [pgArray(keys)]),
        this.point
      ).select('entry_id', 'corporation_id', 'vid')) as Row[]
      return new Map(
        rows.map((r) => [idText(r.entry_id), { corporationId: idText(r.corporation_id), vid: String(r.vid) }])
      )
    },
    () => null
  )

  private readonly identifiers = new Loader<IdentifierRow[]>(
    async (vids) => {
      const clean = [...new Set(vids.map(cleanText))]
      const { rows } = (await this.db.raw(
        `SELECT h.id, h.vs_id, h.vid, h.acquired_at, h.acquired_height, h.replaced_at, h.replaced_height, h.transition_until,
           (SELECT min(n.id) FROM vid_history n WHERE n.vs_id = h.vs_id AND n.id > h.id) AS successor
         FROM vid_history h
         WHERE h.vid = ANY(?::text[]) AND h.acquired_height <= ?::int8
         ORDER BY h.acquired_height, h.vs_id, h.id`,
        [pgArray(clean), this.height]
      )) as { rows: Row[] }
      const owners = new Map<string, { corporationId: string; vid: string } | null>()
      for (const vs of new Set(rows.map((r) => idText(r.vs_id)))) owners.set(vs, null)
      const found = (await inForce(
        this.db('verifiable_service_v').whereRaw('entry_id = ANY(?::int8[])', [pgArray([...owners.keys()])]),
        this.point
      ).select('entry_id', 'corporation_id', 'vid')) as Row[]
      for (const r of found)
        owners.set(idText(r.entry_id), { corporationId: idText(r.corporation_id), vid: String(r.vid) })
      const byVid = new Map<string, IdentifierRow[]>()
      for (const r of rows) {
        const owner = owners.get(idText(r.vs_id))
        if (!owner) continue
        const row = seenAt(vidRowOf(r), this.point.height)
        const replaced = row.replacedAt !== null
        const out: IdentifierRow = {
          vsId: String(row.vsId),
          corporationId: owner.corporationId,
          vid: row.vid,
          currentVid: owner.vid,
          acquiredAt: row.acquiredAt,
          acquiredHeight: row.acquiredHeight,
          replacedAt: row.replacedAt,
          replacedHeight: row.replacedHeight,
          replacedOrder: replaced ? BigInt(r.successor === null ? row.id : (r.successor as string)) : null,
          transitionUntil: row.transitionUntil,
        }
        const list = byVid.get(row.vid) ?? []
        list.push(out)
        byVid.set(row.vid, list)
      }
      return new Map(vids.map((v) => [v, byVid.get(cleanText(v)) ?? []]))
    },
    () => []
  )

  identifierRows(vid: string): Promise<IdentifierRow[]> {
    return this.identifiers.get(vid)
  }

  async entry(vsId: string): Promise<EntryRow | null> {
    const s = await this.services.get(vsId)
    return s ? { vsId, corporationId: s.corporationId, currentVid: s.vid } : null
  }

  // schemas, ecosystems -----------------------------------------------------------------------------------------------

  private readonly schemas = new Loader<SchemaRow | null>(
    async (keys) => {
      const rows = (await inForce(
        this.db('credential_schema_v').whereRaw('entry_id = ANY(?::int8[])', [pgArray(keys)]),
        this.point
      ).select(
        'entry_id',
        'ecosystem_id',
        'presentation_mode',
        'credential_format',
        'credential_anchoring',
        'digest_algorithm',
        'issuer_onboarding_mode',
        'holder_onboarding_mode',
        'json_schema_digest_sri',
        'ecs_kind'
      )) as Row[]
      return new Map(
        rows.map((r) => [
          idText(r.entry_id),
          {
            id: idText(r.entry_id),
            ecosystemId: idText(r.ecosystem_id),
            presentationMode: String(r.presentation_mode),
            credentialFormat: String(r.credential_format),
            credentialAnchoring: String(r.credential_anchoring),
            digestAlgorithm: String(r.digest_algorithm).toLowerCase() === 'sha512' ? 'sha512' : 'sha384',
            issuerOnboardingMode: String(r.issuer_onboarding_mode),
            holderOnboardingMode: String(r.holder_onboarding_mode),
            jsonSchemaDigestSri: String(r.json_schema_digest_sri),
            ecsKind: (text(r.ecs_kind) as SchemaRow['ecsKind']) ?? null,
          },
        ])
      )
    },
    () => null
  )

  schema(id: string): Promise<SchemaRow | null> {
    return this.schemas.get(id)
  }

  private readonly jsonSchemas = new Loader<string | null>(
    async (ids) => {
      const found = await jsonSchemasOf(this.db, ids.map(Number), this.point.height)
      return new Map([...found].map(([id, text]) => [String(id), text]))
    },
    () => null
  )

  jsonSchema(id: string): Promise<string | null> {
    return this.jsonSchemas.get(id)
  }

  private readonly conformances = new Loader<boolean | null>(
    (keys) => conformancesOf(this.db, keys),
    () => null
  )

  conformance(credentialKey: string, jsonSchema: string): Promise<boolean | null> {
    return this.conformances.get(conformanceKey(credentialKey, jsonSchema))
  }

  private readonly ecosystems = new Loader<EcosystemRow | null>(
    async (keys) => {
      const rows = (await inForce(
        this.db('ecosystem_v').whereRaw('entry_id = ANY(?::int8[])', [pgArray(keys)]),
        this.point
      ).select('entry_id', 'vs_id')) as Row[]
      const moves = await vsRowsOf(
        this.db,
        rows.map((r) => idText(r.entry_id)),
        this.point.height
      )
      return new Map(
        rows.map((r) => {
          const id = idText(r.entry_id)
          return [
            id,
            {
              id,
              vsId: idText(r.vs_id),
              moves: moves
                .filter((m) => String(m.ecosystemId) === id && m.untilHeight !== null)
                .map((m) => ({
                  formerVsId: String(m.vsId),
                  untilHeight: m.untilHeight as number,
                  until: m.until as bigint,
                  transitionUntil: m.transitionUntil,
                })),
            },
          ]
        })
      )
    },
    () => null
  )

  ecosystem(id: string): Promise<EcosystemRow | null> {
    return this.ecosystems.get(id)
  }

  // The history rows of an ecosystem's entry, as the block sees them (for the `ecosystems` section)
  ecosystemVsHistory(ecosystemId: string): Promise<EcosystemVsRow[]> {
    return vsRowsOf(this.db, [ecosystemId], this.point.height)
  }

  // material ------------------------------------------------------------------------------------------------------------

  private readonly vtjscs = new Loader<VtjscRow | null>(
    async (urls) => {
      const rows = (await inForce(
        this.db('vtjsc_record_v')
          .whereRaw('url_digest = ANY(ARRAY(SELECT resolver_digest(u) FROM unnest(?::text[]) AS u))', [pgArray(urls)])
          .whereRaw('url = ANY(?::text[])', [pgArray(urls)]),
        this.point
      ).select('*')) as Row[]
      return new Map(
        rows.map((r) => [
          String(r.url),
          {
            url: String(r.url),
            resolves: r.resolves === true,
            vprRef: text(r.vpr_ref),
            digestSri: text(r.digest_sri),
            signerDid: text(r.signer_did),
            vprSchemaId: text(r.vpr_schema_id),
            listedFrom: listedFromOf(r.listed_from),
            proof: proofOf(r),
          },
        ])
      )
    },
    () => null
  )

  vtjsc(url: string): Promise<VtjscRow | null> {
    return this.vtjscs.get(url)
  }

  // The ecosystems each DID identifies at the block, archived ones included, as the `ecosystems` section selects them:
  // only those of the entries that hold or held it can match
  private readonly ecosystemIds = new Loader<string[]>(
    async (dids) => {
      const rowsOf = await Promise.all(dids.map((did) => this.identifierRows(did)))
      const entriesOf = rowsOf.map((rows) => new Set(rows.map((r) => r.vsId)))
      const entries = [...new Set(entriesOf.flatMap((e) => [...e]))]
      if (entries.length === 0) return new Map()
      const candidates = (await ecosystemsOfEntries(
        inForce(this.db('ecosystem_v as v'), this.point, 'v'),
        'v',
        entries,
        this.point.height
      )
        .orderBy('v.entry_id')
        .select('v.entry_id', 'v.vs_id')) as Row[]
      const moves = new Map<string, EcosystemMove[]>()
      for (const part of chunked(candidates)) {
        await Promise.all(
          part.map(async (c) => {
            const id = idText(c.entry_id)
            moves.set(id, (await this.ecosystem(id))?.moves ?? [])
          })
        )
      }
      return new Map(
        dids.map((did, i) => {
          const held = entriesOf[i]
          const matched = candidates.filter((c) => {
            const id = idText(c.entry_id)
            const own = moves.get(id) ?? []
            return (
              (held.has(idText(c.vs_id)) || own.some((m) => held.has(m.formerVsId))) &&
              ecosystemMatchOf(rowsOf[i], this.point.timeNs, idText(c.vs_id), own)
            )
          })
          return [did, matched.map((c) => idText(c.entry_id))]
        })
      )
    },
    () => []
  )

  ecosystemsOf(did: string): Promise<string[]> {
    return this.ecosystemIds.get(did)
  }

  // The records listed for each Ecosystem DID: those whose copy in force names a schema of an ecosystem the DID identifies
  // (archived ones included), from the block stored for that ecosystem
  private readonly listings = new Loader<VtjscListing[]>(
    async (dids) => {
      const ecosystemsOfDid = await Promise.all(dids.map((did) => this.ecosystemsOf(did)))
      const ecosystemIds = [...new Set(ecosystemsOfDid.flat())]
      if (ecosystemIds.length === 0) return new Map()
      const schemaRows = (await inForce(
        this.db('credential_schema_v').whereRaw('ecosystem_id = ANY(?::int8[])', [pgArray(ecosystemIds)]),
        this.point
      ).select('entry_id', 'ecosystem_id', 'json_schema_digest_sri')) as Row[]
      if (schemaRows.length === 0) return new Map()
      const ecosystemOfSchema = new Map(schemaRows.map((r) => [idText(r.entry_id), idText(r.ecosystem_id)]))
      const digestOfSchema = new Map(schemaRows.map((r) => [idText(r.entry_id), String(r.json_schema_digest_sri)]))
      const current = (await inForce(
        this.db('vtjsc_record_v').whereRaw('vpr_schema_id = ANY(?::int8[])', [pgArray([...ecosystemOfSchema.keys()])]),
        this.point
      ).select(
        'url',
        'vpr_schema_id',
        'listed_from',
        'digest_sri',
        'signer_did',
        'error',
        'proof_valid',
        'proof_error',
        'proof_method',
        'proof_key',
        'proof_keys'
      )) as Row[]
      const ofEcosystem = new Map<string, Row[]>()
      for (const r of current) {
        const ecosystemId = ecosystemOfSchema.get(idText(r.vpr_schema_id)) as string
        ofEcosystem.set(ecosystemId, [...(ofEcosystem.get(ecosystemId) ?? []), r])
      }
      return new Map(
        dids.map((did, i) => {
          const out: VtjscListing[] = []
          for (const ecosystemId of ecosystemsOfDid[i]) {
            for (const r of ofEcosystem.get(ecosystemId) ?? []) {
              const schemaId = idText(r.vpr_schema_id)
              const issuer = text(r.signer_did)
              const from = listedFromOf(r.listed_from)[ecosystemId]
              if (issuer === null || from === undefined || from > this.point.height) continue
              const proof = proofOf(r)
              out.push({
                url: String(r.url),
                schemaId,
                digestSriMatches: text(r.digest_sri) === digestOfSchema.get(schemaId),
                issuer,
                proofFailure:
                  proof.ok === true
                    ? null
                    : proof.error === 'DID_DOCUMENT_NOT_FETCHED' || proof.error === 'DID_METHOD_NOT_ALLOWED'
                      ? proof.error
                      : 'VTJSC_SIGNATURE_INVALID',
                verificationMethods:
                  proof.ok === true && usedKeys(proof).length > 0
                    ? usedKeys(proof).map((k) => ({
                        id: k.verificationMethod,
                        digestSri: k.digestSri,
                        expires: k.expires,
                        revoked: k.revoked,
                      }))
                    : null,
                error: text(r.error) as FetchError | null,
              })
            }
          }
          return [did, out.sort((a, b) => (a.url < b.url ? -1 : a.url > b.url ? 1 : 0))]
        })
      )
    },
    () => []
  )

  vtjscsOf(did: string): Promise<VtjscListing[]> {
    return this.listings.get(did)
  }

  private readonly materials = new Loader<DidMaterial | null>(
    async (dids) => {
      const evals = (await inForce(
        this.db('did_evaluation_v as e')
          .leftJoin('resolver_artifact as a', 'a.id', 'e.did_document_artifact_id')
          .leftJoin('resolver_blob as b', 'b.sha256', 'a.blob_sha256')
          .whereRaw('e.did = ANY(?::text[])', [pgArray(dids)]),
        this.point,
        'e'
      ).select(
        'e.did',
        'e.valid_from',
        'e.did_document_fetched_height',
        'e.did_document_error',
        'e.services',
        'b.bytes'
      )) as Row[]
      if (evals.length === 0) return new Map()
      const pairs = [pgArray(evals.map((e) => String(e.did))), pgArray(evals.map((e) => idText(e.valid_from)))]
      const children = async (table: string): Promise<Row[]> =>
        (
          await this.db.raw(
            `SELECT c.* FROM ${table} c JOIN unnest(?::text[], ?::int8[]) k(did, ef) ON c.did = k.did AND c.eval_from = k.ef
             ORDER BY c.did, c.eval_from, c.ord`,
            pairs
          )
        ).rows as Row[]
      const [vps, creds] = await Promise.all([children('did_linked_vp'), children('did_credential')])
      const out = new Map<string, DidMaterial>()
      for (const e of evals) {
        const did = String(e.did)
        const from = idText(e.valid_from)
        const own = <T extends Row>(rows: T[]): T[] => rows.filter((r) => r.did === did && idText(r.eval_from) === from)
        const credentials = own(creds)
        const keyOf = (r: Row): string => String(r.identity_sha256)
        const bytes = e.bytes as Uint8Array | null
        out.set(did, {
          did,
          didDocumentFetchedAtBlock:
            e.did_document_fetched_height === null ? null : toRowNumber(e.did_document_fetched_height as string),
          didDocumentError: (text(e.did_document_error) as FetchError | null) ?? null,
          keys: bytes ? (didKeysOf(bytes, did) ?? []) : [],
          services: (e.services as ServiceEntry[] | null) ?? [],
          presentations: own(vps).map((p): PresentationRow => {
            const detail = (p.detail ?? {}) as {
              fetchedAtBlock?: number | null
              fetchedAtTime?: string | null
              credentialIds?: (string | null)[]
              notYetValid?: { id: string | null; digestSri: string; validFromNs: string; vtjscUrl?: string | null }[]
              proofKeys?: ProofKey[] | null
            }
            const signed = p.signature_valid === true
            return {
              serviceId: String(p.service_id),
              endpoint: String(p.endpoint),
              fetched: p.fetched === true,
              fetchedAtBlock: detail.fetchedAtBlock ?? null,
              fetchedAtTime: detail.fetchedAtTime == null ? null : BigInt(detail.fetchedAtTime),
              signatureValid: p.signature_valid === null ? null : signed,
              proofKeys: p.fetched === true ? keyList(detail.proofKeys) : null,
              error: (text(p.error) as FetchError | null) ?? null,
              credentialKeys: credentials
                .filter((c) => ((c.linked_vp_ords as unknown[]) ?? []).map(Number).includes(Number(p.ord)))
                .map(keyOf),
              credentialIds: p.fetched === true ? (detail.credentialIds ?? []) : [],
              notYetValid: (detail.notYetValid ?? []).map((n) => ({
                id: n.id,
                digestSri: n.digestSri,
                validFrom: BigInt(n.validFromNs),
                vtjscUrl: n.vtjscUrl ?? null,
              })),
            }
          }),
          credentials: credentials.map((c): CredentialRow => {
            const detail = (c.detail ?? {}) as {
              datesValid?: boolean
              validFromNs?: string | null
              validUntilNs?: string | null
              validUntilRest?: boolean
              document?: Record<string, unknown> | null
              digestSri?: string
            }
            // the exact instants are in `detail`; the columns are cut to what a bigint column holds
            const exact = (key: 'validFromNs' | 'validUntilNs', column: unknown): bigint | null =>
              key in detail ? (detail[key] == null ? null : BigInt(detail[key] as string)) : ns(column)
            return {
              key: keyOf(c),
              digestSri: detail.digestSri as string,
              id: text(c.credential_id),
              container: c.format === 'W3C_VTC' ? 'W3C_VTC' : 'OTHER',
              issuerDid: text(c.issuer_did),
              subjectId: text(c.subject_id),
              vtjscUrl: text(c.vtjsc_url),
              validFrom: exact('validFromNs', c.valid_from_ns),
              validUntil: exact('validUntilNs', c.valid_until_ns),
              datesValid: detail.datesValid !== false,
              validUntilRest: detail.validUntilRest === true,
              claims: (c.claims as Record<string, unknown> | null) ?? {},
              document: detail.document ?? null,
              digests:
                c.digest_sha384 === null || c.digest_sha512 === null
                  ? null
                  : { sha384: String(c.digest_sha384), sha512: String(c.digest_sha512) },
              proof: proofOf(c),
              vtjscSchemaId: text(c.vtjsc_schema_id),
              unlisted: (typeof c.unlisted === 'string'
                ? JSON.parse(c.unlisted)
                : c.unlisted) as UnlistedOutcome | null,
            }
          }),
        })
      }
      return out
    },
    () => null
  )

  material(did: string): Promise<DidMaterial | null> {
    return this.materials.get(did)
  }

  // anchorings and digests ------------------------------------------------------------------------------------------

  private readonly anchoringsOf = new Loader<AnchoringRow[]>(
    async (digests) => {
      const rows = (await inForce(
        this.db('exchange_record_v')
          .where('kind', 'ISSUANCE')
          .whereRaw('credential_digest = ANY(?::text[])', [pgArray(digests)]),
        this.point
      )
        .orderBy('entry_id')
        .select(
          'entry_id',
          'tx_hash',
          'height',
          'time_ns',
          'msg_index',
          'exchange_id',
          'payer_vs_id',
          'schema_id',
          'credential_digest',
          'issuer_accreditation_id',
          'issuer_vs_id',
          'credential_valid_until',
          'digest_entry_id'
        )) as Row[]
      const out = new Map<string, AnchoringRow[]>()
      for (const r of rows) {
        const digest = String(r.credential_digest)
        const list = out.get(digest) ?? []
        list.push({
          txHash: String(r.tx_hash),
          height: toRowNumber(r.height as string),
          time: toNs(r.time_ns as string),
          msgIndex: Number(r.msg_index),
          exchangeId: text(r.exchange_id),
          payerVsId: idText(r.payer_vs_id),
          schemaId: idText(r.schema_id),
          digest,
          issuerAccreditationId: text(r.issuer_accreditation_id),
          issuerVsId: text(r.issuer_vs_id),
          credentialValidUntil: ns(r.credential_valid_until),
          digestEntryId: text(r.digest_entry_id),
        })
        out.set(digest, list)
      }
      return out
    },
    () => []
  )

  anchorings(digest: string): Promise<AnchoringRow[]> {
    return this.anchoringsOf.get(digest)
  }

  private readonly digests = new Loader<DigestRow | null>(
    async (keys) => {
      const rows = (await inForce(
        this.db('digest_v').whereRaw('entry_id = ANY(?::int8[])', [pgArray(keys)]),
        this.point
      ).select(
        'entry_id',
        'digest',
        'vs_id',
        'schema_id',
        'created',
        'revoked',
        'expires',
        'deleted',
        'deleted_at',
        'end_reason'
      )) as Row[]
      return new Map(
        rows.map((r) => [
          idText(r.entry_id),
          {
            id: idText(r.entry_id),
            digest: String(r.digest),
            vsId: idText(r.vs_id),
            schemaId: text(r.schema_id),
            createdAt: toNs(r.created as string),
            revoked: ns(r.revoked),
            expires: ns(r.expires),
            deleted: r.deleted === true,
            deletedAt: ns(r.deleted_at),
            endReason: text(r.end_reason),
          },
        ])
      )
    },
    () => null
  )

  digestRow(id: string): Promise<DigestRow | null> {
    return this.digests.get(id)
  }

  // accreditations ----------------------------------------------------------------------------------------------------

  // The ancestor walk meets, nearest first, an excluded participation or an excluded owner
  private async excludedAboveKinds(
    entryIds: string[]
  ): Promise<
    Map<string, { kind: 'PARTICIPATION' | 'CORPORATION'; at: NonNullable<AccreditationRow['excludedAboveAt']> }>
  > {
    const out = new Map<
      string,
      { kind: 'PARTICIPATION' | 'CORPORATION'; at: NonNullable<AccreditationRow['excludedAboveAt']> }
    >()
    if (entryIds.length === 0) return out
    const live = (alias: string): string => inForceSql(alias, this.point.head)
    const { rows } = (await this.db.raw(
      `SELECT DISTINCT ON (c.entry_id) c.entry_id, COALESCE(xpd.excluded, false) AS participation,
         an.entry_id AS ancestor_id, an.vs_id AS ancestor_vs_id, an.schema_id AS ancestor_schema_id,
         an.role AS ancestor_role, xsv.corporation_id AS ancestor_corporation_id
       FROM accreditation_ancestors c
       JOIN accreditation_v an ON an.entry_id = c.ancestor_id AND ${live('an')}
       ${barredJoinsSql('an', live, 'x')}
       WHERE c.entry_id = ANY (CAST(:ids AS int8[])) AND ${entryExcludedSql('x')}
       ORDER BY c.entry_id, c.depth`,
      { ids: pgArray(entryIds), height: this.height }
    )) as { rows: Row[] }
    for (const r of rows) {
      out.set(idText(r.entry_id), {
        kind: r.participation === true ? 'PARTICIPATION' : 'CORPORATION',
        at: {
          id: idText(r.ancestor_id),
          vsId: idText(r.ancestor_vs_id),
          schemaId: idText(r.ancestor_schema_id),
          role: String(r.ancestor_role) as AccreditationRole,
          corporationId: idText(r.ancestor_corporation_id),
        },
      })
    }
    return out
  }

  private async accreditationRows(rows: Row[]): Promise<AccreditationRow[]> {
    if (rows.length === 0) return []
    const entryIds = rows.map((r) => idText(r.entry_id))
    const flags = await this.reads.flagsOf(entryIds.map(Number))
    const above = entryIds.filter((id) => flags.get(Number(id))?.excluded_above === true)
    const kinds = await this.excludedAboveKinds(above)
    return rows.map((r) => {
      const id = idText(r.entry_id)
      const f = flags.get(Number(id))
      const row: AccreditationRow = {
        id,
        schemaId: idText(r.schema_id),
        role: String(r.role) as AccreditationRole,
        vsId: idText(r.vs_id),
        validatorAccreditationId: text(r.validator_accreditation_id),
        effectiveFrom: ns(r.effective_from),
        effectiveUntil: ns(r.effective_until),
        recognized: f?.recognized === true,
        excludedAbove: f?.excluded_above === true,
        deleted: r.deleted === true,
        deletedAt: ns(r.deleted_at),
      }
      const above = kinds.get(id)
      if (above) {
        row.excludedAboveKind = above.kind
        row.excludedAboveAt = above.at
      }
      return row
    })
  }

  private readonly accreditations = new Loader<AccreditationRow | null>(
    async (keys) => {
      const rows = (await inForce(
        this.db('accreditation_v').whereRaw('entry_id = ANY(?::int8[])', [pgArray(keys)]),
        this.point
      ).select(
        'entry_id',
        'schema_id',
        'role',
        'vs_id',
        'validator_accreditation_id',
        'effective_from',
        'effective_until',
        'deleted',
        'deleted_at'
      )) as Row[]
      return new Map((await this.accreditationRows(rows)).map((a) => [a.id, a]))
    },
    () => null
  )

  accreditation(id: string): Promise<AccreditationRow | null> {
    return this.accreditations.get(id)
  }

  private readonly byEntry = new Loader<AccreditationRow[]>(
    async (keys) => {
      const parts = keys.map((k) => k.split('|'))
      const rows = (await inForce(
        this.db('accreditation_v as a').join(
          this.db.raw('unnest(?::int8[], ?::int8[], ?::text[]) as k(vs, sch, rl)', [
            pgArray(parts.map((p) => p[2])),
            pgArray(parts.map((p) => p[0])),
            pgArray(parts.map((p) => p[1])),
          ]),
          (j) => j.on('a.vs_id', 'k.vs').andOn('a.schema_id', 'k.sch').andOn('a.role', 'k.rl')
        ),
        this.point,
        'a'
      )
        .orderBy('a.entry_id')
        .select(
          'a.entry_id',
          'a.schema_id',
          'a.role',
          'a.vs_id',
          'a.validator_accreditation_id',
          'a.effective_from',
          'a.effective_until',
          'a.deleted',
          'a.deleted_at'
        )) as Row[]
      const all = await this.accreditationRows(rows)
      const out = new Map<string, AccreditationRow[]>()
      for (const a of all) {
        const key = `${a.schemaId}|${a.role}|${a.vsId}`
        const list = out.get(key) ?? []
        list.push(a)
        out.set(key, list)
      }
      return out
    },
    () => []
  )

  async accreditationsOf(vsIds: string[], schemaId: string, role: AccreditationRole): Promise<AccreditationRow[]> {
    const lists = await Promise.all([...new Set(vsIds)].map((v) => this.byEntry.get(`${schemaId}|${role}|${v}`)))
    return lists.flat().sort((a, b) => Number(BigInt(a.id) - BigInt(b.id)))
  }

  // exclusions --------------------------------------------------------------------------------------------------------

  private readonly participationFlags = new Loader<boolean>(
    async (keys) => {
      const parts = keys.map((k) => k.split('|'))
      const rows = (await inForce(
        this.db('participation_trust_deposit_v as p').join(
          this.db.raw('unnest(?::int8[], ?::int8[], ?::text[]) as k(vs, sch, rl)', [
            pgArray(parts.map((p) => p[0])),
            pgArray(parts.map((p) => p[1])),
            pgArray(parts.map((p) => p[2])),
          ]),
          (j) => j.on('p.vs_id', 'k.vs').andOn('p.schema_id', 'k.sch').andOn('p.role', 'k.rl')
        ),
        this.point,
        'p'
      )
        .where('p.deleted', false)
        .select('p.vs_id', 'p.schema_id', 'p.role', 'p.excluded')) as Row[]
      return new Map(rows.map((r) => [`${idText(r.vs_id)}|${idText(r.schema_id)}|${r.role}`, r.excluded === true]))
    },
    () => false
  )

  participationExcluded(vsId: string, schemaId: string, role: AccreditationRole): Promise<boolean> {
    return this.participationFlags.get(`${vsId}|${schemaId}|${role}`)
  }

  private readonly deposits = new Loader<DepositSummaryRow | null>(
    async (keys) => {
      const rows = (await inForce(
        this.db('trust_deposit_v').whereRaw('entry_id = ANY(?::int8[])', [pgArray(keys)]),
        this.point
      ).select('*', this.db.raw(`${barredSql()} AS barred`))) as Row[]
      return new Map(
        rows.map((r) => [
          idText(r.entry_id),
          {
            corporationId: idText(r.entry_id),
            tu: String(r.tu),
            fiatCost: String(r.fiat_cost),
            unrepaidSlash: String(r.unrepaid_slash),
            unrepaidFiat: String(r.unrepaid_fiat),
            slashCount: Number(r.slash_count),
            excluded: r.excluded === true,
            barred: r.barred === true,
          },
        ])
      )
    },
    () => null
  )

  async corporationExcluded(corporationId: string): Promise<boolean> {
    return (await this.deposits.get(corporationId))?.excluded === true
  }

  // The trust deposit of a corporation at the block
  depositOf(corporationId: string): Promise<DepositSummaryRow | null> {
    return this.deposits.get(corporationId)
  }

  // The participation of a key at the block: the live deposit, else the latest ended one
  async participationOf(
    vsId: string,
    schemaId: string,
    role: AccreditationRole
  ): Promise<ParticipationSummaryRow | null> {
    const key = participationKey({ vsId: Number(vsId), schemaId: Number(schemaId), role })
    const { rows } = (await this.db.raw(
      `SELECT v.*, ${barredSql('v')} AS barred FROM participation_trust_deposit_keys k
       JOIN participation_trust_deposit_v v ON v.entry_id = k.entry_id
       WHERE k.key = :key AND ${inForceSql('v', this.point.head)}
       ORDER BY v.deleted ASC, v.entry_id DESC LIMIT 1`,
      { key, height: this.height }
    )) as { rows: Row[] }
    const r = rows[0]
    if (!r) return null
    return {
      vsId: idText(r.vs_id),
      schemaId: idText(r.schema_id),
      role: String(r.role) as AccreditationRole,
      tu: String(r.tu),
      fiatCost: String(r.fiat_cost),
      unrepaidSlash: String(r.unrepaid_slash),
      unrepaidFiat: String(r.unrepaid_fiat),
      slashCount: Number(r.slash_count),
      excluded: r.excluded === true,
      barred: r.barred === true,
      accreditationIds: ((r.accreditation_ids as unknown[]) ?? []).map(String),
      deleted: r.deleted === true,
      endReason: text(r.end_reason),
    }
  }

  // acceptance ------------------------------------------------------------------------------------------------------------

  private readonly acceptances = new Loader<AcceptanceRow>(
    async (keys) => {
      const out = new Map<string, AcceptanceRow>()
      for (const key of keys) {
        const [eco, corp] = key.split('|')
        const check = await checkAcceptance(
          this.store,
          this.db,
          Number(eco),
          Number(corp),
          this.point.timeNs,
          this.point.height
        )
        if (check === null) continue
        out.set(key, {
          outcome: check.accepted ? 'accepted' : check.inGrace ? 'in_grace' : 'not_accepted',
          isController: check.isController,
          versionInForce: check.versionInForce,
          acceptedVersion: check.acceptedVersion,
          acceptanceDeadline: check.acceptanceDeadline,
        })
      }
      return out
    },
    () => ({
      outcome: 'not_accepted',
      isController: false,
      versionInForce: 0,
      acceptedVersion: null,
      acceptanceDeadline: null,
    })
  )

  acceptance(ecosystemId: string, corporationId: string): Promise<AcceptanceRow> {
    return this.acceptances.get(`${ecosystemId}|${corporationId}`)
  }
}
