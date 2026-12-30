// The recorder's reads over the versioned tables at one block

import { countersAt } from '../../api/exchange/counters'
import { encodeDec18 } from '../../core/encode'
import { pgArray } from '../../core/pg_array'
import type { Db } from '../../core/types'
import { StateReads } from '../../modules/ac/derived'
import { createResolver } from '../eval'
import type { EvalContext } from '../eval/types'
import { parseDidDocument } from '../material/did_document'
import { inForce, type StatePoint } from '../state/loader'
import { SqlStateReader } from '../state/reader'
import { ns } from '../values'
import type { ServiceTerms, StatMembers, StreamReads, StreamView } from './types'

type Row = Record<string, unknown>
type Framework = {
  version: number
  activeSince: string | null
  acceptanceDeadline: string | null
  documents: unknown[]
}

const idText = (v: unknown): string => String(v)
const num = (v: unknown): number => Number(v)
const dec = (v: unknown): string => encodeDec18(String(v))
const nsText = (v: unknown): string | null => ns(v)?.toString() ?? null

const active = (versions: Framework[] | undefined, owner: Row): Framework | undefined =>
  versions?.find((v) => v.version === num(owner.active_version))

const byId = (a: Row, b: Row): number => {
  const x = BigInt(idText(a.entry_id))
  const y = BigInt(idText(b.entry_id))
  return x < y ? -1 : x > y ? 1 : 0
}

export class SqlStreamReads implements StreamReads {
  private readonly ac: StateReads

  constructor(
    private readonly db: Db,
    private readonly point: StatePoint
  ) {
    this.ac = new StateReads(db, { height: point.height, timeNs: point.timeNs, head: point.head })
  }

  private rows(table: string, alias?: string) {
    return inForce(this.db(alias ? `${table} as ${alias}` : table), this.point, alias)
  }

  async entriesOfCorporation(corporationId: string): Promise<string[]> {
    const rows = (await this.rows('verifiable_service_v')
      .where('corporation_id', corporationId)
      .select('entry_id')
      .orderBy('entry_id')) as Row[]
    return rows.map((r) => idText(r.entry_id))
  }

  async vidsOf(vsId: string): Promise<string[]> {
    const { rows } = (await this.db.raw(
      'SELECT DISTINCT vid FROM vid_history WHERE vs_id = ?::int8 AND acquired_height <= ?::int8',
      [vsId, String(this.point.height)]
    )) as { rows: Row[] }
    return rows.map((r) => String(r.vid))
  }

  async corporationVsId(corporationId: string): Promise<string | null> {
    const r = (await this.rows('corporation_v').where('entry_id', corporationId).first('vs_id')) as Row | undefined
    return r && r.vs_id !== null ? idText(r.vs_id) : null
  }

  async accreditationVs(id: string): Promise<string | null> {
    const r = (await this.rows('accreditation_v').where('entry_id', id).first('vs_id')) as Row | undefined
    return r ? idText(r.vs_id) : null
  }

  // versions of a governance framework owner with their documents
  private async frameworks(
    column: 'corporation_id' | 'ecosystem_id',
    ids: string[]
  ): Promise<Map<string, Framework[]>> {
    const out = new Map<string, Framework[]>(ids.map((i) => [i, []]))
    if (ids.length === 0) return out
    const versions = (await this.rows('governance_framework_version_v')
      .whereRaw(`${column} = ANY(?::int8[])`, [pgArray(ids)])
      .orderBy('entry_id')
      .select('entry_id', column, 'version', 'active_since', 'acceptance_deadline')) as Row[]
    const docs = (await this.rows('governance_framework_document_v')
      .whereRaw('gfv_id = ANY(?::int8[])', [pgArray(versions.map((v) => idText(v.entry_id)))])
      .orderBy([{ column: 'gfv_id' }, { column: 'language_key' }, { column: 'entry_id' }])
      .select('gfv_id', 'language', 'url', 'digest_sri')) as Row[]
    for (const v of versions) {
      out.get(idText(v[column]))?.push({
        version: num(v.version),
        activeSince: nsText(v.active_since),
        acceptanceDeadline: nsText(v.acceptance_deadline),
        documents: docs
          .filter((d) => idText(d.gfv_id) === idText(v.entry_id))
          .map((d) => ({ language: String(d.language), url: String(d.url), digestSri: String(d.digest_sri) })),
      })
    }
    return out
  }

  async corporation(corporationId: string, deposit: boolean): Promise<unknown | null> {
    const c = (await this.rows('corporation_v').where('entry_id', corporationId).first()) as Row | undefined
    if (!c) return null
    if (deposit) {
      const d = (await this.rows('trust_deposit_v').where('entry_id', corporationId).first()) as Row | undefined
      return { tu: dec(d?.tu ?? 0), fiatCost: dec(d?.fiat_cost ?? 0) }
    }
    const [frameworks, accepted, td] = await Promise.all([
      this.frameworks('corporation_id', [corporationId]),
      this.rows('ecosystem_acceptance_v')
        .where('corporation_id', corporationId)
        .orderBy('ecosystem_id')
        .select('ecosystem_id', 'version') as Promise<Row[]>,
      this.rows('trust_deposit_v').where('entry_id', corporationId).first() as Promise<Row | undefined>,
    ])
    return {
      vsId: c.vs_id === null ? null : idText(c.vs_id),
      sponsorCorporationId: c.sponsor_corporation_id === null ? null : idText(c.sponsor_corporation_id),
      activeVersion: num(c.active_version),
      acceptedNgfVersion: num(c.accepted_ngf_version),
      governanceFramework: active(frameworks.get(corporationId), c),
      acceptances: accepted.map((a) => ({ ecosystemId: idText(a.ecosystem_id), version: num(a.version) })),
      // none before the first mint, which changes none of these
      deposit: {
        unrepaidSlash: dec(td?.unrepaid_slash ?? 0),
        slashCount: num(td?.slash_count ?? 0),
        excluded: td?.excluded === true,
      },
    }
  }

  // the participations of an entry: the live deposit of a key, else the latest ended one
  private async participations(vsId: string): Promise<Row[]> {
    const rows = (await this.rows('participation_trust_deposit_v')
      .where('vs_id', vsId)
      .orderBy('entry_id')
      .select('*')) as Row[]
    const by = new Map<string, Row>()
    for (const r of rows) {
      const key = `${idText(r.schema_id)}|${r.role}`
      const known = by.get(key)
      if (
        !known ||
        (known.deleted === true && r.deleted !== true) ||
        (known.deleted === r.deleted && byId(r, known) > 0)
      ) {
        by.set(key, r)
      }
    }
    return [...by.values()]
  }

  async accreditations(vsId: string, deposit: boolean): Promise<unknown> {
    if (deposit) {
      return (await this.participations(vsId))
        .map((p) => ({
          schemaId: idText(p.schema_id),
          role: String(p.role),
          tu: dec(p.tu),
          fiatCost: dec(p.fiat_cost),
        }))
        .sort((a, b) =>
          a.schemaId === b.schemaId ? (a.role < b.role ? -1 : 1) : Number(a.schemaId) - Number(b.schemaId)
        )
    }
    const entries = (await this.rows('accreditation_v')
      .where('vs_id', vsId)
      .orderBy('entry_id')
      .select(
        'entry_id',
        'schema_id',
        'role',
        'validator_accreditation_id',
        'onboarding_state',
        'effective_from',
        'effective_until',
        'deleted',
        'end_reason'
      )) as Row[]
    const flags = await this.ac.flagsOf(entries.map((e) => num(e.entry_id)))
    const parts = await this.participations(vsId)
    return {
      entries: entries.map((e) => {
        const f = flags.get(num(e.entry_id))
        return {
          id: idText(e.entry_id),
          schemaId: idText(e.schema_id),
          role: String(e.role),
          validatorAccreditationId: e.validator_accreditation_id === null ? null : idText(e.validator_accreditation_id),
          onboardingState: String(e.onboarding_state),
          effectiveFrom: nsText(e.effective_from),
          effectiveUntil: nsText(e.effective_until),
          accreditationState: f?.accreditation_state ?? null,
          recognized: f?.recognized ?? null,
          excludedAbove: f?.excluded_above ?? null,
          renewalPending: f?.renewal_pending ?? null,
          deleted: e.deleted === true,
        }
      }),
      participations: parts
        .map((p) => ({
          schemaId: idText(p.schema_id),
          role: String(p.role),
          unrepaidSlash: dec(p.unrepaid_slash),
          slashCount: num(p.slash_count),
          excluded: p.excluded === true,
          live: p.deleted !== true,
        }))
        .sort((a, b) =>
          a.schemaId === b.schemaId ? (a.role < b.role ? -1 : 1) : Number(a.schemaId) - Number(b.schemaId)
        ),
    }
  }

  async descendants(vsIds: readonly string[], corporationIds: readonly string[]): Promise<string[]> {
    if (vsIds.length === 0 && corporationIds.length === 0) return []
    const { rows } = (await this.db.raw(
      `SELECT DISTINCT d.vs_id FROM accreditation_v r
       JOIN accreditation_ancestors c ON c.ancestor_id = r.entry_id
       JOIN accreditation_v d ON d.entry_id = c.entry_id
       WHERE ${this.live('r')} AND ${this.live('d')}
         AND (r.vs_id = ANY(?::int8[]) OR r.vs_id IN (
           SELECT s.entry_id FROM verifiable_service_v s WHERE ${this.live('s')} AND s.corporation_id = ANY(?::int8[])))`,
      [pgArray(vsIds), pgArray(corporationIds)]
    )) as { rows: Row[] }
    return rows.map((r) => idText(r.vs_id)).sort((a, b) => Number(BigInt(a) - BigInt(b)))
  }

  private live(alias: string): string {
    const h = `${Number(this.point.height)}`
    return this.point.head
      ? `${alias}.valid_to IS NULL`
      : `${alias}.valid_from <= ${h} AND (${alias}.valid_to IS NULL OR ${alias}.valid_to > ${h})`
  }

  private ecosystemRows(vsId: string): Promise<Row[]> {
    return this.rows('ecosystem_v').where('vs_id', vsId).orderBy('entry_id').select('*') as Promise<Row[]>
  }

  private schemaRows(ecosystemIds: string[]): Promise<Row[]> {
    if (ecosystemIds.length === 0) return Promise.resolve([])
    return this.rows('credential_schema_v')
      .whereRaw('ecosystem_id = ANY(?::int8[])', [pgArray(ecosystemIds)])
      .orderBy('entry_id')
      .select('*') as Promise<Row[]>
  }

  async ecosystems(ecosystemIds: readonly string[]): Promise<unknown[]> {
    if (ecosystemIds.length === 0) return []
    const ecos = (await this.rows('ecosystem_v')
      .whereRaw('entry_id = ANY(?::int8[])', [pgArray(ecosystemIds)])
      .orderBy('entry_id')
      .select('*')) as Row[]
    const ids = ecos.map((e) => idText(e.entry_id))
    const [frameworks, schemas] = await Promise.all([this.frameworks('ecosystem_id', ids), this.schemaRows(ids)])
    return ecos.map((e) => ({
      id: idText(e.entry_id),
      vsId: idText(e.vs_id),
      archived: e.archived === true,
      activeVersion: num(e.active_version),
      governanceFramework: active(frameworks.get(idText(e.entry_id)), e),
      schemas: schemas
        .filter((s) => idText(s.ecosystem_id) === idText(e.entry_id))
        .map(({ valid_from: _f, valid_to: _t, modified: _m, root_accreditation_ids: _r, ...rest }) =>
          JSON.parse(JSON.stringify(rest))
        ),
    }))
  }

  async ecosystemEntries(): Promise<string[]> {
    const rows = (await this.rows('ecosystem_v').distinct('vs_id')) as Row[]
    return rows.map((r) => idText(r.vs_id)).sort((a, b) => Number(BigInt(a) - BigInt(b)))
  }

  async statistics(vsId: string): Promise<StatMembers | null> {
    const entry = (await this.rows('verifiable_service_v').where('entry_id', vsId).first('entry_id')) as Row | undefined
    if (!entry) return null
    const h = this.point.height
    const ecos = await this.ecosystemRows(vsId)
    const ecoIds = ecos.map((e) => idText(e.entry_id))
    const [accs, schemas, parts, corp] = await Promise.all([
      this.rows('accreditation_v').where('vs_id', vsId).select('entry_id') as Promise<Row[]>,
      this.schemaRows(ecoIds),
      this.participations(vsId),
      this.rows('corporation_v').where('vs_id', vsId).first('entry_id') as Promise<Row | undefined>,
    ])
    const [own, accC, ecoC, schC, td] = await Promise.all([
      countersAt(this.db, 'VERIFIABLE_SERVICE', [vsId], h),
      countersAt(
        this.db,
        'ACCREDITATION',
        accs.map((a) => idText(a.entry_id)),
        h
      ),
      countersAt(this.db, 'ECOSYSTEM', ecoIds, h),
      countersAt(
        this.db,
        'CREDENTIAL_SCHEMA',
        schemas.map((s) => idText(s.entry_id)),
        h
      ),
      corp
        ? (this.rows('trust_deposit_v').where('entry_id', idText(corp.entry_id)).first('tu') as Promise<
            Row | undefined
          >)
        : Promise.resolve(undefined),
    ])
    return {
      service: own.get(vsId) ?? { issued: 0, verified: 0 },
      accreditations: new Map(
        accs.map((a) => [idText(a.entry_id), accC.get(idText(a.entry_id)) ?? { issued: 0, verified: 0 }])
      ),
      participations: new Map(
        parts.map((p) => [
          `${idText(p.schema_id)}|${p.role}`,
          { schemaId: idText(p.schema_id), role: String(p.role), tu: dec(p.tu) },
        ])
      ),
      ecosystems: new Map(ecoIds.map((i) => [i, ecoC.get(i) ?? { issued: 0, verified: 0 }])),
      credentialSchemas: new Map(
        schemas.map((s) => [idText(s.entry_id), schC.get(idText(s.entry_id)) ?? { issued: 0, verified: 0 }])
      ),
      corporation: corp && td ? { id: idText(corp.entry_id), tu: dec(td.tu) } : null,
    }
  }

  async service(vsId: string): Promise<ServiceTerms | null> {
    const r = (await this.rows('verifiable_service_v').where('entry_id', vsId).first()) as Row | undefined
    if (!r) return null
    return {
      vsAccount: String(r.vs_account),
      msgTypes: (r.msg_types as string[]) ?? [],
      period: r.period === null ? null : Number(r.period),
      spendLimit: (r.spend_limit as ServiceTerms['spendLimit']) ?? [],
      feeSpendLimit: (r.fee_spend_limit as ServiceTerms['feeSpendLimit']) ?? [],
    }
  }

  async verificationMethods(did: string): Promise<{ id: string; digestSri: string | null }[]> {
    const { rows } = (await this.db.raw(
      `SELECT b.bytes FROM did_evaluation_v e
       JOIN resolver_artifact a ON a.id = e.did_document_artifact_id
       JOIN resolver_blob b ON b.sha256 = a.blob_sha256
       WHERE e.did = ? AND ${this.live('e')}`,
      [did]
    )) as { rows: Row[] }
    const doc = rows.length > 0 ? parseDidDocument(rows[0].bytes as Uint8Array, did) : null
    return [...(doc?.methods.values() ?? [])]
      .map((m) => ({ id: m.id, digestSri: m.digestSri ?? null }))
      .sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0))
  }

  async digestDids(digest: string): Promise<string[]> {
    const { rows } = (await this.db.raw(
      `SELECT DISTINCT d.did FROM resolver_digest_did d
       JOIN did_evaluation_v e ON e.did = d.did AND e.valid_from = d.eval_from AND ${this.live('e')}
       WHERE d.digest = ?`,
      [digest]
    )) as { rows: Row[] }
    return rows.map((r) => String(r.did))
  }

  async vtjscChanges(): Promise<{ url: string; before: string | null; after: string | null }[]> {
    const { rows } = (await this.db.raw(
      `SELECT r.url, p.vpr_schema_id AS before, r.vpr_schema_id AS after FROM vtjsc_record_v r
       LEFT JOIN vtjsc_record_v p ON p.url_digest = r.url_digest AND p.url = r.url AND p.valid_to = r.valid_from
       WHERE r.valid_from = ?::int8 ORDER BY r.url`,
      [String(this.point.height)]
    )) as { rows: Row[] }
    return rows.map((r) => ({
      url: String(r.url),
      before: r.before === null ? null : idText(r.before),
      after: r.after === null ? null : idText(r.after),
    }))
  }
}

// The view of a block: the evaluator and the reads, over the same point
export function sqlView(db: Db, point: StatePoint, context: EvalContext): StreamView {
  const reader = new SqlStateReader(db, point)
  return {
    height: point.height,
    time: point.timeNs,
    resolver: createResolver(reader, context),
    reader,
    reads: new SqlStreamReads(db, point),
  }
}
