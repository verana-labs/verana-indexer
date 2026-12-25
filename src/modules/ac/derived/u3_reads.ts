import { chunked, pgArray } from '../../../core/pg_array'
import type { Db } from '../../../core/types'
import { storedNs } from '../../_values'
import { checkEcosystem, networkVersionInForce, type VersionRow, versionRowOf } from '../../gf/check_acceptance'
import { barredSql } from '../../td/barred'
import { type ParticipationRef, participationKey } from '../../td/participation'
import { type ReadPoint, StateReads } from './u1_state'
import type { Party } from './u3_tables'

// The reads of the action tables at one block: one statement per kind of row for a whole set, cached, so the number of
// statements does not grow with the page.

type Row = Record<string, unknown>

const toId = (v: unknown): number => Number(v)

export interface EntryRow {
  id: number
  vsId: number
  schemaId: number
  role: string
  effectiveFrom: bigint | null
  effectiveUntil: bigint | null
  validatorId: number | null
  pending: boolean
  deleted: boolean
  endReason: string | null
}

export interface SchemaRow {
  id: number
  ecosystemId: number
  issuerMode: string
  verifierMode: string
  holderMode: string
  rootIds: number[]
}

// The live deposit of a participation
export interface DepositRead {
  tu: boolean
  debt: boolean
  excluded: boolean
  barred: boolean
  entryIds: number[]
}

export interface TrustRead {
  debt: boolean
  excluded: boolean
  barred: boolean
}

export interface NetworkRead {
  inForce: VersionRow | null
  deadline: bigint | null
}

export class ActionReads {
  readonly timeNs: bigint
  readonly height: number
  private readonly entryRows = new Map<number, EntryRow | null>()
  private readonly vsOwners = new Map<number, number | null>()
  private readonly schemaRows = new Map<number, SchemaRow | null>()
  private readonly controllers = new Map<number, number | null>()
  private readonly corporations = new Map<number, number | null>()
  private readonly trustDebts = new Map<number, TrustRead>()
  private readonly deposits = new Map<string, DepositRead | null>()
  private readonly bars = new Map<string, boolean>()
  private readonly gf = new Map<string, boolean>()
  readonly state: StateReads
  private network: NetworkRead | null = null
  private maxEntries: number | null = null

  constructor(
    readonly db: Db,
    point: ReadPoint,
    state?: StateReads
  ) {
    this.height = point.height
    this.timeNs = point.timeNs
    this.state = state ?? new StateReads(db, point)
  }

  private live(alias: string): string {
    return `${alias}.valid_from <= ${this.height} AND (${alias}.valid_to IS NULL OR ${alias}.valid_to > ${this.height})`
  }

  // Entries as of the block; an id that has no row at the block is absent
  async entries(ids: number[]): Promise<Map<number, EntryRow>> {
    const missing = [...new Set(ids)].filter((id) => !this.entryRows.has(id))
    for (const part of chunked(missing)) {
      const { rows } = (await this.db.raw(
        `SELECT a.entry_id, a.vs_id, a.schema_id, a.role, a.effective_from, a.effective_until, a.validator_accreditation_id,
                a.onboarding_state, a.deleted, a.end_reason
         FROM accreditation_v a WHERE a.entry_id = ANY(?::int8[]) AND ${this.live('a')}`,
        [pgArray(part)]
      )) as { rows: Row[] }
      const found = new Set<number>()
      for (const r of rows) {
        const id = toId(r.entry_id)
        found.add(id)
        this.entryRows.set(id, {
          id,
          vsId: toId(r.vs_id),
          schemaId: toId(r.schema_id),
          role: String(r.role),
          effectiveFrom: storedNs(r.effective_from),
          effectiveUntil: storedNs(r.effective_until),
          validatorId: r.validator_accreditation_id === null ? null : toId(r.validator_accreditation_id),
          pending: r.onboarding_state === 'PENDING',
          deleted: r.deleted === true,
          endReason: r.end_reason === null ? null : String(r.end_reason),
        })
      }
      for (const id of part) if (!found.has(id)) this.entryRows.set(id, null)
    }
    const out = new Map<number, EntryRow>()
    for (const id of ids) {
      const row = this.entryRows.get(id)
      if (row) out.set(id, row)
    }
    return out
  }

  // The corporation owning each service entry
  async owners(vsIds: number[]): Promise<Map<number, number>> {
    const missing = [...new Set(vsIds)].filter((id) => !this.vsOwners.has(id))
    for (const part of chunked(missing)) {
      const { rows } = (await this.db.raw(
        `SELECT s.entry_id, s.corporation_id FROM verifiable_service_v s
         WHERE s.entry_id = ANY(?::int8[]) AND ${this.live('s')}`,
        [pgArray(part)]
      )) as { rows: Row[] }
      const found = new Set<number>()
      for (const r of rows) {
        found.add(toId(r.entry_id))
        this.vsOwners.set(toId(r.entry_id), toId(r.corporation_id))
      }
      for (const id of part) if (!found.has(id)) this.vsOwners.set(id, null)
    }
    const out = new Map<number, number>()
    for (const id of vsIds) {
      const owner = this.vsOwners.get(id)
      if (owner !== null && owner !== undefined) out.set(id, owner)
    }
    return out
  }

  async schemas(ids: number[]): Promise<Map<number, SchemaRow>> {
    const missing = [...new Set(ids)].filter((id) => !this.schemaRows.has(id))
    for (const part of chunked(missing)) {
      const { rows } = (await this.db.raw(
        `SELECT c.entry_id, c.ecosystem_id, c.issuer_onboarding_mode, c.verifier_onboarding_mode, c.holder_onboarding_mode,
                c.root_accreditation_ids
         FROM credential_schema_v c WHERE c.entry_id = ANY(?::int8[]) AND ${this.live('c')}`,
        [pgArray(part)]
      )) as { rows: Row[] }
      const found = new Set<number>()
      for (const r of rows) {
        const id = toId(r.entry_id)
        found.add(id)
        this.schemaRows.set(id, {
          id,
          ecosystemId: toId(r.ecosystem_id),
          issuerMode: String(r.issuer_onboarding_mode),
          verifierMode: String(r.verifier_onboarding_mode),
          holderMode: String(r.holder_onboarding_mode),
          rootIds: ((r.root_accreditation_ids as unknown[] | null) ?? []).map(toId),
        })
      }
      for (const id of part) if (!found.has(id)) this.schemaRows.set(id, null)
    }
    const out = new Map<number, SchemaRow>()
    for (const id of ids) {
      const row = this.schemaRows.get(id)
      if (row) out.set(id, row)
    }
    return out
  }

  // The corporation controlling each ecosystem: the owner of its service entry
  async controllersOf(ecosystemIds: number[]): Promise<Map<number, number>> {
    const missing = [...new Set(ecosystemIds)].filter((id) => !this.controllers.has(id))
    for (const part of chunked(missing)) {
      const { rows } = (await this.db.raw(
        `SELECT e.entry_id, s.corporation_id FROM ecosystem_v e
         LEFT JOIN verifiable_service_v s ON s.entry_id = e.vs_id AND ${this.live('s')}
         WHERE e.entry_id = ANY(?::int8[]) AND ${this.live('e')}`,
        [pgArray(part)]
      )) as { rows: Row[] }
      const found = new Set<number>()
      for (const r of rows) {
        found.add(toId(r.entry_id))
        this.controllers.set(toId(r.entry_id), r.corporation_id === null ? null : toId(r.corporation_id))
      }
      for (const id of part) if (!found.has(id)) this.controllers.set(id, null)
    }
    const out = new Map<number, number>()
    for (const id of ecosystemIds) {
      const controller = this.controllers.get(id)
      if (controller !== null && controller !== undefined) out.set(id, controller)
    }
    return out
  }

  // The accepted network version of each corporation that exists at the block
  async corporationRows(ids: number[]): Promise<Map<number, number>> {
    const missing = [...new Set(ids)].filter((id) => !this.corporations.has(id))
    for (const part of chunked(missing)) {
      const { rows } = (await this.db.raw(
        `SELECT c.entry_id, c.accepted_ngf_version FROM corporation_v c
         WHERE c.entry_id = ANY(?::int8[]) AND ${this.live('c')}`,
        [pgArray(part)]
      )) as { rows: Row[] }
      const found = new Set<number>()
      for (const r of rows) {
        found.add(toId(r.entry_id))
        this.corporations.set(toId(r.entry_id), toId(r.accepted_ngf_version))
      }
      for (const id of part) if (!found.has(id)) this.corporations.set(id, null)
    }
    const out = new Map<number, number>()
    for (const id of ids) {
      const version = this.corporations.get(id)
      if (version !== null && version !== undefined) out.set(id, version)
    }
    return out
  }

  async corporationExists(id: number): Promise<boolean> {
    return (await this.corporationRows([id])).has(id)
  }

  async networkInForce(): Promise<NetworkRead> {
    if (this.network) return this.network
    const { rows } = (await this.db.raw(
      `SELECT n.network_governance_framework_versions AS ids, n.ngf_acceptance_deadline AS deadline
       FROM network_governance_v n WHERE ${this.live('n')} LIMIT 1`
    )) as { rows: Row[] }
    const row = rows[0]
    const ids = ((row?.ids as unknown[] | null) ?? []).map(toId)
    let versions: VersionRow[] = []
    if (ids.length > 0) {
      const found = (
        (await this.db.raw(
          `SELECT v.entry_id, v.version, v.active_since, v.acceptance_deadline FROM governance_framework_version_v v
           WHERE v.entry_id = ANY(?::int8[]) AND ${this.live('v')}`,
          [pgArray(ids)]
        )) as { rows: Row[] }
      ).rows
      const byId = new Map(found.map((r) => [toId(r.entry_id), versionRowOf(r.entry_id, r)]))
      versions = ids.flatMap((id) => byId.get(id) ?? [])
    }
    this.network = { inForce: networkVersionInForce(versions), deadline: storedNs(row?.deadline) }
    return this.network
  }

  // GF-CHECK-1 of each corporation at the block; a corporation that does not exist fails
  async ngfOk(ids: number[]): Promise<Map<number, boolean>> {
    const accepted = await this.corporationRows(ids)
    const { inForce, deadline } = await this.networkInForce()
    const out = new Map<number, boolean>()
    for (const id of new Set(ids)) {
      const version = accepted.get(id)
      if (version === undefined) out.set(id, false)
      else if (inForce === null || version === inForce.version) out.set(id, true)
      else out.set(id, deadline !== null && this.timeNs < deadline)
    }
    return out
  }

  // An EcosystemBar (e, c) is live at the block
  async barred(pairs: { ecosystemId: number; corporationId: number }[]): Promise<Set<string>> {
    const key = (p: { ecosystemId: number; corporationId: number }): string => `${p.ecosystemId}/${p.corporationId}`
    const missing = [...new Map(pairs.filter((p) => !this.bars.has(key(p))).map((p) => [key(p), p])).values()]
    for (const part of chunked(missing)) {
      const { rows } = (await this.db.raw(
        `SELECT b.ecosystem_id, b.corporation_id FROM ecosystem_bar_v b
         JOIN unnest(?::int8[], ?::int8[]) AS w(e, c) ON w.e = b.ecosystem_id AND w.c = b.corporation_id
         WHERE NOT b.deleted AND ${this.live('b')}`,
        [pgArray(part.map((p) => p.ecosystemId)), pgArray(part.map((p) => p.corporationId))]
      )) as { rows: Row[] }
      const found = new Set(rows.map((r) => `${toId(r.ecosystem_id)}/${toId(r.corporation_id)}`))
      for (const p of part) this.bars.set(key(p), found.has(key(p)))
    }
    return new Set(pairs.filter((p) => this.bars.get(key(p)) === true).map(key))
  }

  // GF-CHECK-3 as Check Acceptance evaluates it, controller included, for every pair not read yet; a pair it cannot
  // evaluate (no such corporation or ecosystem at the block) fails
  private async readGf(pairs: { ecosystemId: number; corporationId: number }[]): Promise<void> {
    const key = (p: { ecosystemId: number; corporationId: number }): string => `${p.ecosystemId}/${p.corporationId}`
    const missing = [...new Map(pairs.filter((p) => !this.gf.has(key(p))).map((p) => [key(p), p])).values()]
    for (const part of chunked(missing)) {
      const { rows } = (await this.db.raw(
        `SELECT w.e, w.c, e.active_version, e.acceptance_deadline, s.corporation_id AS controller,
                g.entry_id AS gfv_id, g.version AS gfv_version, g.active_since, g.acceptance_deadline AS gfv_deadline,
                a.entry_id AS acceptance_id, a.version AS accepted_version, a.accepted
         FROM unnest(?::int8[], ?::int8[]) AS w(e, c)
         JOIN corporation_v co ON co.entry_id = w.c AND ${this.live('co')}
         JOIN ecosystem_v e ON e.entry_id = w.e AND ${this.live('e')}
         LEFT JOIN verifiable_service_v s ON s.entry_id = e.vs_id AND ${this.live('s')}
         LEFT JOIN LATERAL (
           SELECT g.entry_id, g.version, g.active_since, g.acceptance_deadline FROM governance_framework_version_v g
           WHERE g.ecosystem_id = w.e AND g.version = e.active_version AND ${this.live('g')}
           ORDER BY g.entry_id LIMIT 1) g ON true
         LEFT JOIN LATERAL (
           SELECT a.entry_id, a.version, a.accepted FROM ecosystem_acceptance_v a
           WHERE a.ecosystem_id = w.e AND a.corporation_id = w.c AND ${this.live('a')}
           ORDER BY a.entry_id LIMIT 1) a ON true`,
        [pgArray(part.map((p) => p.ecosystemId)), pgArray(part.map((p) => p.corporationId))]
      )) as { rows: Row[] }
      const found = new Set<string>()
      for (const r of rows) {
        const pair = { ecosystemId: toId(r.e), corporationId: toId(r.c) }
        found.add(key(pair))
        const check = checkEcosystem(
          {
            activeVersion: toId(r.active_version),
            acceptanceDeadline: storedNs(r.acceptance_deadline),
            controller: r.controller === null ? null : toId(r.controller),
            versionRow:
              r.gfv_id === null
                ? null
                : versionRowOf(r.gfv_id, {
                    version: r.gfv_version,
                    active_since: r.active_since,
                    acceptance_deadline: r.gfv_deadline,
                  }),
            acceptance:
              r.acceptance_id === null
                ? null
                : {
                    id: toId(r.acceptance_id),
                    version: toId(r.accepted_version),
                    accepted: storedNs(r.accepted) as bigint,
                  },
          },
          pair.corporationId,
          this.timeNs
        )
        this.gf.set(key(pair), check.passes)
      }
      for (const p of part) if (!found.has(key(p))) this.gf.set(key(p), false)
    }
  }

  // The parties of ecosystems, for all of them at once: each corporation's three predicates; the controller of an ecosystem
  // is exempt from the last two
  async partiesOf(
    requests: { ecosystemId: number; controller: number | null; corporationIds: number[] }[]
  ): Promise<Map<number, Map<number, Party>>> {
    const sets = requests.map((r) => ({ ...r, ids: [...new Set(r.corporationIds)] }))
    const ngf = await this.ngfOk(sets.flatMap((r) => r.ids))
    const others = sets.flatMap((r) =>
      r.ids.filter((id) => id !== r.controller).map((corporationId) => ({ ecosystemId: r.ecosystemId, corporationId }))
    )
    const bars = await this.barred(others)
    await this.readGf(others)
    const out = new Map<number, Map<number, Party>>()
    for (const r of sets) {
      const parties = new Map<number, Party>()
      for (const id of r.ids) {
        const ngfOk = ngf.get(id) === true
        parties.set(
          id,
          id === r.controller
            ? { id, ngfOk, gfOk: true, barOk: true }
            : {
                id,
                ngfOk,
                gfOk: this.gf.get(`${r.ecosystemId}/${id}`) === true,
                barOk: !bars.has(`${r.ecosystemId}/${id}`),
              }
        )
      }
      out.set(r.ecosystemId, parties)
    }
    return out
  }

  // `unrepaid_slash` > 0 and `excluded` of each corporation's trust deposit; none reads false
  async trustDeposits(ids: number[]): Promise<Map<number, TrustRead>> {
    const missing = [...new Set(ids)].filter((id) => !this.trustDebts.has(id))
    for (const part of chunked(missing)) {
      const { rows } = (await this.db.raw(
        `SELECT t.entry_id, t.unrepaid_slash > 0 AS debt, t.excluded, ${barredSql('t')} AS barred FROM trust_deposit_v t
         WHERE t.entry_id = ANY(?::int8[]) AND ${this.live('t')}`,
        [pgArray(part)]
      )) as { rows: Row[] }
      const found = new Set<number>()
      for (const r of rows) {
        found.add(toId(r.entry_id))
        this.trustDebts.set(toId(r.entry_id), {
          debt: r.debt === true,
          excluded: r.excluded === true,
          barred: r.barred === true,
        })
      }
      for (const id of part)
        if (!found.has(id)) this.trustDebts.set(id, { debt: false, excluded: false, barred: false })
    }
    return new Map(ids.map((id) => [id, this.trustDebts.get(id) as TrustRead]))
  }

  // The live deposit of each participation, none when the key has none
  async depositsOf(refs: ParticipationRef[]): Promise<Map<string, DepositRead | null>> {
    const missing = [
      ...new Map(
        refs.filter((r) => !this.deposits.has(participationKey(r))).map((r) => [participationKey(r), r])
      ).values(),
    ]
    for (const part of chunked(missing)) {
      const { rows } = (await this.db.raw(
        `SELECT p.vs_id, p.schema_id, p.role, p.tu > 0 AS has_tu, p.unrepaid_slash > 0 AS debt, p.excluded, ${barredSql('p')} AS barred, p.accreditation_ids
         FROM unnest(?::int8[], ?::int8[], ?::text[]) AS w(vs_id, schema_id, role)
         JOIN participation_trust_deposit_v p ON p.vs_id = w.vs_id AND p.schema_id = w.schema_id AND p.role = w.role
         WHERE NOT p.deleted AND ${this.live('p')}`,
        [pgArray(part.map((r) => r.vsId)), pgArray(part.map((r) => r.schemaId)), pgArray(part.map((r) => r.role))]
      )) as { rows: Row[] }
      const found = new Map<string, DepositRead>()
      for (const r of rows)
        found.set(participationKey({ vsId: toId(r.vs_id), schemaId: toId(r.schema_id), role: String(r.role) }), {
          tu: r.has_tu === true,
          debt: r.debt === true,
          excluded: r.excluded === true,
          barred: r.barred === true,
          entryIds: ((r.accreditation_ids as unknown[] | null) ?? []).map(toId),
        })
      for (const r of part) this.deposits.set(participationKey(r), found.get(participationKey(r)) ?? null)
    }
    return new Map(refs.map((r) => [participationKey(r), this.deposits.get(participationKey(r)) ?? null]))
  }

  // `accreditation_max_entries_per_participation` in force at the block
  async maxEntriesPerParticipation(): Promise<number> {
    if (this.maxEntries !== null) return this.maxEntries
    const { rows } = (await this.db.raw(
      `SELECT m.accreditation_max_entries_per_participation AS max FROM module_params_ac_v m WHERE ${this.live('m')} LIMIT 1`
    )) as { rows: Row[] }
    this.maxEntries = rows[0] ? Number(rows[0].max) : Number.MAX_SAFE_INTEGER
    return this.maxEntries
  }

  // `accreditation_state` of the live entries at the point
  async liveStates(entries: EntryRow[]): Promise<Map<number, string>> {
    const flags = await this.state.flagsOf(entries.filter((e) => !e.deleted).map((e) => e.id))
    return new Map([...flags].map(([id, f]) => [id, f.accreditation_state]))
  }
}
