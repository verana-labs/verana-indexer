// Seeds a Timeline of States into a fresh database and starts the real API over it. One snapshot is the state from its
// block on: a row is closed at the snapshot where it changes or goes away. Flags the tables derive (accreditation
// states, barred, excluded above) are stored as the inputs that derive them; the shadow rows of the head are written
// from the State as given.
import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import knexFactory, { type Knex } from 'knex'
import { ensurePartition } from '../../src/core/store/partitions'
import type { Trx } from '../../src/core/types'
import { compositeKey } from '../../src/core/types'
import { getConfigForEnv } from '../../src/knexfile'
import { SELF_PRESENTATION } from '../../src/resolver/presented_index'
import { openState } from '../../src/resolver/state'
import { recordBlock, sqlView, writeRecord } from '../../src/resolver/stream'
import type { Api } from '../spec/m1b/_harness'
import { BenNode } from '../spec/m5b/_ben_node'
import type {
  AcceptanceSpec,
  AccreditationSpec,
  EcosystemSpec,
  EvaluationSpec,
  ParticipationSpec,
  SchemaSpec,
  ServiceSpec,
  Snapshot,
  State,
  Timeline,
} from '../spec/m8/_contract'
import { documentOf, identityOf, instantNs, modelDigest, modelMethod, schemaTextOf, timeAt } from '../spec/m8/_world'
import { notifyProcessed, startApi, syncRecording } from './api_harness'
import { digestSriOf, fetchOf, keyOfModel, presentedIds, storedSchemaOf, storedVtjsc } from './m8_seams'

type Row = Record<string, unknown>

const PARTITION_STEP = 1_000_000
const b64 = (s: string): string => Buffer.from(s, 'utf8').toString('base64')
const sha = (bytes: Buffer): string => createHash('sha256').update(bytes).digest('hex')

interface Snap {
  height: number
  state: State
}

interface Version {
  row: Row
  from: number
  to: number | null
  extra?: unknown
}

export interface SeedReport {
  database: string
  // what the tables derive differently from the State at the head, per accreditation id
  flagMismatches: string[]
}

// The row versions of a table over the snapshots: a row is closed where it changes or is absent
function versions(
  snaps: Snap[],
  rowsOf: (s: State, height: number) => Map<string, { row: Row; extra?: unknown }>,
  fromOf?: (row: Row, snapHeight: number) => number
): Version[] {
  const out: Version[] = []
  const open = new Map<string, { json: string; version: Version }>()
  const seen = new Set<string>()
  for (const snap of snaps) {
    const now = rowsOf(snap.state, snap.height)
    for (const [key, held] of [...open]) {
      const cur = now.get(key)
      if (!cur || JSON.stringify(cur.row) !== held.json) {
        held.version.to = snap.height
        out.push(held.version)
        open.delete(key)
      }
    }
    for (const [key, cur] of now) {
      if (open.has(key)) continue
      const from = fromOf && !seen.has(key) ? Math.min(snap.height, fromOf(cur.row, snap.height)) : snap.height
      seen.add(key)
      open.set(key, { json: JSON.stringify(cur.row), version: { row: cur.row, from, to: null, extra: cur.extra } })
    }
  }
  for (const held of open.values()) out.push(held.version)
  return out
}

const stamp = (v: Version): Row => ({
  ...v.row,
  valid_from: String(v.from),
  valid_to: v.to === null ? null : String(v.to),
})

async function insertAll(db: Knex, table: string, rows: Row[]): Promise<void> {
  for (let i = 0; i < rows.length; i += 500) await db(table).insert(rows.slice(i, i + 500))
}

const jsonOf = (v: unknown): string => JSON.stringify(v)

// Ids of keyed rows: stable per key across snapshots
class Ids {
  private readonly ids = new Map<string, number>()
  of(key: string): number {
    let id = this.ids.get(key)
    if (id === undefined) {
      id = this.ids.size + 1
      this.ids.set(key, id)
    }
    return id
  }
  keys(): string[] {
    return [...this.ids.keys()]
  }
}

export async function seedWorld(db: Knex, timeline: Timeline): Promise<SeedReport> {
  const snaps: Snap[] = [...timeline.snapshots]
    .sort((a, b) => a.height - b.height)
    .map((s) => ({ height: s.height, state: s.state }))
  const last = snaps[snaps.length - 1]
  const clock = timeline.clock
  const nsAt = (h: number): bigint => instantNs(timeAt(clock, h))
  const ns = (iso: string | null | undefined): string | null =>
    iso === null || iso === undefined ? null : instantNs(iso).toString()
  const headNs = nsAt(timeline.head)

  // blocks, segment, state ---------------------------------------------------------------------------------------------
  await db.transaction(async (trx) => {
    for (let h = timeline.firstHeight; h <= timeline.head; h++) {
      await ensurePartition(trx as unknown as Trx, 'blocks', h, PARTITION_STEP)
    }
    const blocks: Row[] = []
    for (let h = timeline.firstHeight; h <= timeline.head; h++)
      blocks.push({
        height: String(h),
        time_ns: nsAt(h).toString(),
        hash: `H${h}`.padEnd(64, '0'),
        tx_count: 0,
        segment: 1,
      })
    await insertAll(trx, 'blocks', blocks)
  })
  await db('segments').insert({
    seq: 1,
    chain_id: timeline.vprId,
    kind: 'FIRST',
    initial_height: String(timeline.firstHeight),
    genesis_time_ns: instantNs(timeline.genesisTime ?? timeAt(clock, 0)).toString(),
    genesis_hash: null,
    last_height: null,
    vpr_id: timeline.vprId,
  })
  await db('indexer_state')
    .where('id', 1)
    .update({
      processed_height: String(timeline.head),
      chain_applied_height: String(timeline.head),
      processed_time_ns: headNs.toString(),
      processed_at_ns: (BigInt(Date.now()) * 1_000_000n).toString(),
      vpr_id: timeline.vprId,
      history_complete: last.state.historyComplete,
    })

  // whitelist and peg --------------------------------------------------------------------------------------------------
  const seen = new Set<number>()
  for (const s of snaps) {
    if (seen.has(s.state.ecsWhitelistFromHeight)) continue
    seen.add(s.state.ecsWhitelistFromHeight)
    await db('ecs_whitelist_version').insert({
      from_height: String(s.state.ecsWhitelistFromHeight),
      ecosystem_ids: [...s.state.ecsWhitelist],
      entries: JSON.stringify(s.state.ecsWhitelist.map((id) => ({ id, listed: '9999-12-31T23:59:59Z' }))),
    })
  }
  let peg: string | null = null
  for (const s of snaps) {
    if (s.state.tuPeg === peg) continue
    await db('td_epoch_state').insert({
      height: String(s.height),
      time_ns: nsAt(s.height).toString(),
      kind: peg === null ? 'GENESIS' : 'CLOSE',
      peg: s.state.tuPeg,
      gas: '0',
      epoch_origin: '0',
      last_closed_epoch: peg === null ? null : '0',
      peg_epoch: peg === null ? null : '0',
      peg_height: String(s.height),
      peg_time_ns: nsAt(s.height).toString(),
    })
    peg = s.state.tuPeg
  }

  // services and identifiers --------------------------------------------------------------------------------------------
  const vidAt = (sv: ServiceSpec, h: number): string => {
    const open = sv.vids.filter((v) => v.acquiredHeight <= h && (v.replacedHeight === null || v.replacedHeight > h))
    return open.length ? open[open.length - 1].vid : (sv.vids[0]?.vid ?? '')
  }
  // the identifier of an entry changes at the heights its identifiers are acquired and replaced, not only at snapshots
  const snapHeights = new Set(snaps.map((x) => x.height))
  const probeHeights = new Set(snapHeights)
  for (const sn of snaps)
    for (const sv of sn.state.services)
      for (const v of sv.vids)
        for (const h of [v.acquiredHeight, v.replacedHeight])
          if (h !== null && h <= timeline.head && h >= timeline.firstHeight) probeHeights.add(h)
  const serviceSnaps: Snap[] = [...probeHeights]
    .sort((a, b) => a - b)
    .map((h) => ({ height: h, state: (snaps.filter((x) => x.height <= h).pop() ?? snaps[0]).state }))
  const serviceRows = versions(serviceSnaps, (s, h) => {
    const m = new Map<string, { row: Row }>()
    for (const sv of s.services) {
      if (!snapHeights.has(h) && Math.min(...sv.vids.map((v) => v.acquiredHeight)) > h) continue
      const created = nsAt(Math.min(...sv.vids.map((v) => v.acquiredHeight), h)).toString()
      m.set(sv.id, {
        row: {
          entry_id: sv.id,
          id: sv.id,
          corporation_id: sv.corporationId,
          vid: vidAt(sv, h),
          vs_account: sv.vsAccount ?? '',
          msg_types: [...sv.msgTypes],
          period: sv.period === null ? null : String(sv.period),
          spend_limit: jsonOf(sv.spendLimit),
          fee_spend_limit: jsonOf(sv.feeSpendLimit),
          created,
          modified: created,
        },
      })
    }
    return m
  })
  await insertAll(db, 'verifiable_service_v', serviceRows.map(stamp))
  // identifier history is never lost: the latest snapshot's view of each identifier wins
  const held = new Map<string, { id: string; v: ServiceSpec['vids'][number] }>()
  for (const s of snaps)
    for (const sv of s.state.services)
      for (const v of sv.vids) held.set(`${sv.id}|${v.vid}|${v.acquiredHeight}`, { id: sv.id, v })
  const vidRows: Row[] = []
  let vidId = 1
  for (const { id, v } of [...held.values()].sort(
    (a, b) => Number(BigInt(a.id) - BigInt(b.id)) || a.v.acquiredHeight - b.v.acquiredHeight
  )) {
    vidRows.push({
      id: String(vidId++),
      vs_id: id,
      vid: v.vid,
      acquired_at: nsAt(v.acquiredHeight).toString(),
      acquired_height: String(v.acquiredHeight),
      replaced_at: v.replacedHeight === null ? null : nsAt(v.replacedHeight).toString(),
      replaced_height: v.replacedHeight === null ? null : String(v.replacedHeight),
      transition_until: ns(v.transitionUntil),
    })
  }
  await insertAll(db, 'vid_history', vidRows)

  // corporations and trust deposits ------------------------------------------------------------------------------------
  await insertAll(
    db,
    'corporation_v',
    versions(snaps, (s) => {
      const m = new Map<string, { row: Row }>()
      for (const c of s.corporations)
        m.set(c.id, {
          row: {
            entry_id: c.id,
            id: c.id,
            policy_address: c.policyAddress,
            created: ns(c.created),
            language: c.language,
            vs_id: c.vsId,
            active_version: c.activeVersion,
            sponsor_corporation_id: c.sponsorCorporationId,
            accepted_ngf_version: c.acceptedNgfVersion,
            acceptance_deadline: null,
            modified: ns(c.created),
          },
        })
      return m
    }).map(stamp)
  )
  await insertAll(
    db,
    'trust_deposit_v',
    versions(snaps, (s) => {
      const m = new Map<string, { row: Row }>()
      for (const c of s.corporations)
        if (c.deposit)
          m.set(c.id, {
            row: {
              entry_id: c.id,
              corporation_id: c.id,
              tu: c.deposit.tu,
              fiat_cost: c.deposit.fiatCost,
              unrepaid_slash: c.deposit.unrepaidSlash,
              unrepaid_fiat: c.deposit.unrepaidSlash,
              slash_count: c.deposit.slashCount,
              excluded: c.deposit.excluded,
            },
          })
      return m
    }).map(stamp)
  )

  // ecosystems, acceptances ---------------------------------------------------------------------------------------------
  const ecoOf = (s: State, id: string): EcosystemSpec | undefined => s.ecosystems.find((e) => e.id === id)
  const graceDeadline = (s: State, ecosystemId: string): string | null =>
    s.acceptances.find((a) => a.ecosystemId === ecosystemId && a.outcome === 'in_grace' && a.acceptanceDeadline)
      ?.acceptanceDeadline ?? null
  await insertAll(
    db,
    'ecosystem_v',
    versions(snaps, (s) => {
      const m = new Map<string, { row: Row }>()
      for (const e of s.ecosystems)
        m.set(e.id, {
          row: {
            entry_id: e.id,
            id: e.id,
            vs_id: e.vsId,
            created: ns(e.created),
            archived: e.archived,
            language: 'en',
            active_version: e.activeVersion,
            acceptance_deadline: ns(graceDeadline(s, e.id)),
            archived_at: e.archived ? ns(e.created) : null,
            creation_fee: null,
            modified: ns(e.created),
          },
        })
      return m
    }).map(stamp)
  )
  const histories = new Map<string, EcosystemSpec['vsHistory']>()
  for (const s of snaps) for (const e of s.state.ecosystems) histories.set(e.id, e.vsHistory)
  const historyRows: Row[] = []
  let historyId = 1
  for (const [ecosystemId, rows] of histories)
    for (const r of rows)
      historyRows.push({
        id: String(historyId++),
        ecosystem_id: ecosystemId,
        vs_id: r.vsId,
        from_at: nsAt(r.fromHeight).toString(),
        from_height: String(r.fromHeight),
        until_at: r.untilHeight === null ? null : nsAt(r.untilHeight).toString(),
        until_height: r.untilHeight === null ? null : String(r.untilHeight),
        transition_until: ns(r.transitionUntil),
      })
  await insertAll(db, 'ecosystem_vs_history', historyRows)

  const acceptanceVersion = (a: AcceptanceSpec, active: number): number | null => {
    if (a.outcome === 'accepted') return active
    if (a.outcome === 'in_grace')
      return a.acceptedVersion !== null && a.acceptedVersion !== active ? a.acceptedVersion : active - 1
    return a.acceptedVersion !== null && a.acceptedVersion !== active ? a.acceptedVersion : null
  }
  const acceptanceIds = new Ids()
  const acceptanceKey = (a: AcceptanceSpec): string => compositeKey(a.ecosystemId, a.corporationId)
  const acceptanceVersions = versions(snaps, (s, h) => {
    const m = new Map<string, { row: Row }>()
    for (const a of s.acceptances) {
      const eco = ecoOf(s, a.ecosystemId)
      const v = eco ? acceptanceVersion(a, eco.activeVersion) : null
      if (v === null) continue
      m.set(acceptanceKey(a), {
        row: {
          entry_id: String(acceptanceIds.of(acceptanceKey(a))),
          ecosystem_id: a.ecosystemId,
          corporation_id: a.corporationId,
          version: v,
          accepted: nsAt(h).toString(),
        },
      })
    }
    return m
  })
  await insertAll(db, 'ecosystem_acceptance_v', acceptanceVersions.map(stamp))
  await writeKeys(db, 'ecosystem_acceptance_keys', acceptanceIds, acceptanceVersions)

  // governance framework versions ---------------------------------------------------------------------------------------
  const gfIds = new Ids()
  const gfDocs: Row[] = []
  const gfVersions = versions(snaps, (s, h) => {
    const m = new Map<string, { row: Row; extra?: unknown }>()
    const add = (
      owner: 'ecosystem_id' | 'corporation_id',
      id: string,
      gf: NonNullable<EcosystemSpec['governanceFramework']>
    ): void => {
      const key = `${owner}/${id}/${gf.version}`
      m.set(key, {
        row: {
          entry_id: String(gfIds.of(key)),
          id: String(gfIds.of(key)),
          ecosystem_id: owner === 'ecosystem_id' ? id : null,
          corporation_id: owner === 'corporation_id' ? id : null,
          created: nsAt(h).toString(),
          version: gf.version,
          active_since: ns(gf.activeSince),
          acceptance_deadline: null,
        },
        extra: gf.documents,
      })
    }
    for (const e of s.ecosystems) if (e.governanceFramework) add('ecosystem_id', e.id, e.governanceFramework)
    for (const c of s.corporations) if (c.governanceFramework) add('corporation_id', c.id, c.governanceFramework)
    return m
  })
  await insertAll(db, 'governance_framework_version_v', gfVersions.map(stamp))
  let docId = 1
  for (const v of gfVersions) {
    const docs = v.extra as { language: string; url: string; digestSri: string }[]
    for (const d of docs) {
      gfDocs.push({
        entry_id: String(docId),
        id: String(docId),
        gfv_id: v.row.entry_id,
        created: nsAt(v.from).toString(),
        language: d.language,
        url: d.url,
        digest_sri: d.digestSri,
        modified: null,
        valid_from: String(v.from),
        valid_to: v.to === null ? null : String(v.to),
      })
      docId++
    }
  }
  await insertAll(db, 'governance_framework_document_v', gfDocs)

  // schemas -------------------------------------------------------------------------------------------------------------
  await insertAll(
    db,
    'credential_schema_v',
    versions(snaps, (s) => {
      const m = new Map<string, { row: Row }>()
      for (const c of s.schemas) m.set(c.id, { row: schemaRow(c, ns(c.created) as string) })
      return m
    }).map(stamp)
  )

  const jsonSchemas = new Map<string, Row>()
  for (const snap of snaps) {
    for (const c of snap.state.schemas) {
      jsonSchemas.set(c.id, { schema_id: c.id, json_schema: schemaTextOf(c), created_height: '0' })
    }
  }
  await insertAll(db, 'credential_schema_json', [...jsonSchemas.values()])

  // accreditations ------------------------------------------------------------------------------------------------------
  const accRow = (a: AccreditationSpec): Row => {
    const created = ns(a.effectiveFrom) ?? nsAt(timeline.firstHeight).toString()
    return {
      entry_id: a.id,
      id: a.id,
      schema_id: a.schemaId,
      role: a.role,
      vs_id: a.vsId,
      created,
      effective_from: ns(a.effectiveFrom),
      effective_until: ns(a.effectiveUntil),
      validation_fees: '0',
      issuance_fees: '0',
      verification_fees: '0',
      validator_accreditation_id: a.validatorAccreditationId,
      onboarding_state: a.onboardingState,
      onboarding_exp: null,
      onboarding_last_state_change: created,
      onboarding_fees: '0',
      onboarding_deposit: '0',
      onboarding_funding_account: '',
      onboarding_summary_digest: '',
      issuance_fee_discount: '0',
      verification_fee_discount: '0',
      vua_reward_rate: null,
      modified: created,
      adjusted: null,
      deleted: a.deleted,
      deleted_at: a.deleted ? created : null,
      deleted_height: a.deleted ? String(timeline.firstHeight) : null,
      swept_height: null,
      end_reason: a.endReason,
      deleted_tx_hash: null,
    }
  }
  await insertAll(
    db,
    'accreditation_v',
    versions(snaps, (s) => {
      const m = new Map<string, { row: Row }>()
      for (const a of s.accreditations) m.set(a.id, { row: accRow(a) })
      return m
    }).map(stamp)
  )
  const everyAccreditation = new Map<string, AccreditationSpec>()
  for (const s of snaps) for (const a of s.state.accreditations) everyAccreditation.set(a.id, a)
  const closure: Row[] = []
  for (const a of everyAccreditation.values()) {
    const seenIds = new Set<string>([a.id])
    let up = a.validatorAccreditationId
    for (let depth = 1; up !== null && !seenIds.has(up); depth++) {
      closure.push({ entry_id: a.id, ancestor_id: up, depth })
      seenIds.add(up)
      up = everyAccreditation.get(up)?.validatorAccreditationId ?? null
    }
  }
  await insertAll(db, 'accreditation_ancestors', closure)

  // participations and bars ----------------------------------------------------------------------------------------------
  const partIds = new Ids()
  const partKey = (p: ParticipationSpec): string => compositeKey(p.vsId, p.schemaId, p.role)
  const partVersions = versions(snaps, (s) => {
    const m = new Map<string, { row: Row }>()
    for (const p of s.participations)
      m.set(partKey(p), {
        row: {
          entry_id: String(partIds.of(partKey(p))),
          vs_id: p.vsId,
          schema_id: p.schemaId,
          role: p.role,
          tu: p.tu,
          fiat_cost: p.fiatCost,
          unrepaid_slash: p.unrepaidSlash,
          unrepaid_fiat: p.unrepaidSlash,
          slash_count: p.slashCount,
          excluded: p.excluded,
          accreditation_ids: s.accreditations
            .filter((a) => !a.deleted && a.vsId === p.vsId && a.schemaId === p.schemaId && a.role === p.role)
            .map((a) => a.id),
          deleted: false,
        },
      })
    return m
  })
  await insertAll(db, 'participation_trust_deposit_v', partVersions.map(stamp))
  await writeKeys(db, 'participation_trust_deposit_keys', partIds, partVersions)
  const barIds = new Ids()
  const barVersions = versions(snaps, (s) => {
    const m = new Map<string, { row: Row }>()
    for (const b of s.ecosystemBars) {
      const key = compositeKey(b.ecosystemId, b.corporationId)
      m.set(key, {
        row: {
          entry_id: String(barIds.of(key)),
          ecosystem_id: b.ecosystemId,
          corporation_id: b.corporationId,
          participations: jsonOf([]),
          deleted: false,
        },
      })
    }
    return m
  })
  await insertAll(db, 'ecosystem_bar_v', barVersions.map(stamp))
  await writeKeys(db, 'ecosystem_bar_keys', barIds, barVersions)

  // anchorings and digests -------------------------------------------------------------------------------------------------
  const anchoringIds = new Ids()
  await insertAll(
    db,
    'exchange_record_v',
    versions(
      snaps,
      (s) => {
        const m = new Map<string, { row: Row }>()
        s.anchorings.forEach((a) => {
          const key = `${a.txHash}/${a.msgIndex}/${a.digest}`
          const corp = s.services.find((x) => x.id === a.payerVsId)?.corporationId ?? '0'
          const eco = s.schemas.find((x) => x.id === a.schemaId)?.ecosystemId ?? '0'
          m.set(key, {
            row: {
              entry_id: String(anchoringIds.of(key)),
              kind: 'ISSUANCE',
              exchange_id: a.exchangeId,
              tx_hash: a.txHash.toUpperCase(),
              height: String(a.height),
              time_ns: nsAt(a.height).toString(),
              msg_index: a.msgIndex,
              schema_id: a.schemaId,
              issuer_accreditation_id: a.issuerAccreditationId,
              issuer_vs_id: a.issuerVsId,
              credential_digest: b64(a.digest),
              credential_valid_until: ns(a.credentialValidUntil),
              signer: '',
              ecosystem_id: eco,
              payer_vs_id: a.payerVsId,
              corporation_id: corp,
              issuer_entry_id: String(a.issuerVsId ?? a.payerVsId),
              party_vs_ids: [a.payerVsId],
              party_corporation_ids: [corp],
              stored_digest: a.digestEntryId !== null,
              duplicate: false,
              digest_entry_id: a.digestEntryId,
              settlement: null,
            },
          })
        })
        return m
      },
      (row) => Number(row.height)
    ).map(stamp)
  )
  const digestVersions = versions(
    snaps,
    (s) => {
      const m = new Map<string, { row: Row }>()
      for (const d of s.digests)
        m.set(d.id, {
          row: {
            entry_id: d.id,
            digest: b64(d.digest),
            vs_id: d.vsId,
            schema_id: d.schemaId,
            created: nsAt(d.createdHeight).toString(),
            revoked: ns(d.revoked),
            expires: ns(d.expires),
            revoked_accreditation_id: null,
            source: 'CREDENTIAL_ISSUANCE',
            created_height: String(d.createdHeight),
            anchoring_record_id: null,
            revoked_height: null,
            revoked_tx_hash: null,
            revoked_by_corporation_id: null,
            deleted: d.deleted,
            deleted_at: d.deleted && d.deletedHeight !== null ? nsAt(d.deletedHeight).toString() : null,
            deleted_height: d.deletedHeight === null ? null : String(d.deletedHeight),
            swept_height: null,
            end_reason: d.endReason,
            deleted_tx_hash: null,
          },
        })
      return m
    },
    (row) => Number(row.created_height)
  )
  await insertAll(db, 'digest_v', digestVersions.map(stamp))
  const digestKeys = new Map<string, Version[]>()
  for (const v of digestVersions)
    digestKeys.set(String(v.row.digest), [...(digestKeys.get(String(v.row.digest)) ?? []), v])
  await insertAll(
    db,
    'digest_keys',
    [...digestKeys].map(([key, list]) => keyRow(key, list))
  )

  // material ----------------------------------------------------------------------------------------------------------------
  await seedMaterial(db, snaps, nsAt, ns, timeline.vprId, clock)

  // counters ---------------------------------------------------------------------------------------------------------------
  const counters: Row[] = []
  const lastValue = new Map<string, number>()
  const count = (kind: string, id: string, metric: 'issued' | 'verified', value: number, h: number): void => {
    const key = `${kind}/${id}/${metric}`
    if ((lastValue.get(key) ?? 0) === value) return
    lastValue.set(key, value)
    counters.push({ kind, id, metric, height: String(h), value: String(value) })
  }
  for (const s of snaps) {
    for (const x of s.state.services) {
      count('VERIFIABLE_SERVICE', x.id, 'issued', x.issued, s.height)
      count('VERIFIABLE_SERVICE', x.id, 'verified', x.verified, s.height)
    }
    for (const x of s.state.ecosystems) {
      count('ECOSYSTEM', x.id, 'issued', x.issued, s.height)
      count('ECOSYSTEM', x.id, 'verified', x.verified, s.height)
    }
    for (const x of s.state.schemas) {
      count('CREDENTIAL_SCHEMA', x.id, 'issued', x.issued, s.height)
      count('CREDENTIAL_SCHEMA', x.id, 'verified', x.verified, s.height)
    }
    for (const x of s.state.accreditations) {
      count('ACCREDITATION', x.id, 'issued', x.issued, s.height)
      count('ACCREDITATION', x.id, 'verified', x.verified, s.height)
    }
  }
  await insertAll(db, 'entity_metric_changes', counters)

  // shadow of the head: the flags as the State gives them ----------------------------------------------------------------------
  const head = [...snaps].reverse().find((s) => s.height <= timeline.head) ?? last
  const corpOf = new Map(head.state.services.map((x) => [x.id, x.corporationId]))
  const shadows: Row[] = head.state.accreditations.map((a) => {
    const schema = head.state.schemas.find((x) => x.id === a.schemaId)
    const dep = head.state.participations.find(
      (p) => p.vsId === a.vsId && p.schemaId === a.schemaId && p.role === a.role
    )
    const corp = head.state.corporations.find((c) => c.id === corpOf.get(a.vsId))
    return {
      entry_id: a.id,
      vs_id: a.vsId,
      schema_id: a.schemaId,
      role: a.role,
      ecosystem_id: schema?.ecosystemId ?? '0',
      corporation_id: corpOf.get(a.vsId) ?? '0',
      validator_accreditation_id: a.validatorAccreditationId,
      effective_from: ns(a.effectiveFrom),
      effective_until: ns(a.effectiveUntil),
      live: !a.deleted,
      renewal_pending: a.renewalPending,
      participation_barred: Boolean(dep && (Number(dep.unrepaidSlash) > 0 || dep.excluded)),
      corporation_barred: Boolean(corp?.deposit && (Number(corp.deposit.unrepaidSlash) > 0 || corp.deposit.excluded)),
      participation_excluded: dep?.excluded ?? false,
      corporation_excluded: corp?.deposit?.excluded ?? false,
      counted: true,
      shadow_state: a.accreditationState,
      shadow_active: a.accreditationState === 'ACTIVE',
      shadow_recognized: a.recognized,
      shadow_excluded_above: a.excludedAbove,
      shadow_barred: a.accreditationState === 'BARRED',
    }
  })
  await insertAll(db, 'accreditation_shadow', shadows)
  return { database: '', flagMismatches: [] }
}

function schemaRow(c: SchemaSpec, created: string): Row {
  return {
    entry_id: c.id,
    id: c.id,
    ecosystem_id: c.ecosystemId,
    created,
    archived: c.archived,
    issuer_grantor_accreditation_validity_period: 0,
    verifier_grantor_accreditation_validity_period: 0,
    issuer_accreditation_validity_period: 0,
    verifier_accreditation_validity_period: 0,
    holder_accreditation_validity_period: 0,
    issuer_onboarding_mode: c.issuerOnboardingMode,
    verifier_onboarding_mode: c.verifierOnboardingMode,
    verifier_credential_schema_ids: [...c.verifierCredentialSchemaIds],
    holder_onboarding_mode: c.holderOnboardingMode,
    subject_kind: 'SUBJECT_KIND_SERVICE',
    presentation_mode: c.presentationMode,
    credential_format: c.credentialFormat,
    credential_anchoring: c.credentialAnchoring,
    presentation_validity_period: '0',
    pricing_asset_type: 'TU',
    pricing_asset: 'tu',
    digest_algorithm: c.digestAlgorithm,
    root_accreditation_ids: [],
    json_schema_id: `schema-${c.id}`,
    title: `Schema ${c.id}`,
    description: '',
    json_schema_digest_sri: c.jsonSchemaDigestSri,
    ecs_kind: c.ecsKind,
    archived_at: c.archived ? created : null,
    modified: created,
  }
}

// The key row of a keyed entity: live when its last version is open
function keyRow(key: string, list: Version[]): Row {
  const open = list.some((v) => v.to === null)
  return {
    key,
    entry_id: String(list[0].row.entry_id),
    live: open,
    created_height: String(Math.min(...list.map((v) => v.from))),
    ended_height: open ? null : String(Math.max(...list.map((v) => v.to ?? 0))),
  }
}

async function writeKeys(db: Knex, table: string, ids: Ids, all: Version[]): Promise<void> {
  const names = ids.keys()
  const by = new Map<string, Version[]>()
  for (const v of all) {
    const key = names[Number(v.row.entry_id) - 1]
    by.set(key, [...(by.get(key) ?? []), v])
  }
  await insertAll(
    db,
    table,
    [...by].map(([key, list]) => keyRow(key, list))
  )
}

// The own evaluations of DIDs and the VTJSC records
async function seedMaterial(
  db: Knex,
  snaps: Snap[],
  nsAt: (h: number) => bigint,
  ns: (iso: string | null | undefined) => string | null,
  vprId: string,
  clockOf: Timeline['clock']
): Promise<void> {
  // the state of the last snapshot at or before a block
  const stateAt = (h: number): State => (snaps.filter((x) => x.height <= h).at(-1) ?? snaps[0]).state
  const evals = versions(snaps, (s) => {
    const m = new Map<string, { row: Row; extra?: unknown }>()
    for (const e of s.evaluations) m.set(e.did, { row: { did: e.did, _e: e }, extra: e })
    return m
  })
  let artifactId = 1
  const blobs = new Map<string, Row>()
  const artifactOf = new Map<string, string>()
  const evalRows: Row[] = []
  const vps: Row[] = []
  const creds: Row[] = []
  const presented = new Map<string, Row>()
  const issuers = new Map<string, Row>()
  const artifacts: Row[] = []
  for (const v of evals) {
    const e = v.extra as EvaluationSpec
    let artifact: string | null = null
    if (e.keys.length + (e.otherKeys?.length ?? 0) > 0) {
      const doc = {
        '@context': ['https://www.w3.org/ns/did/v1'],
        id: e.did,
        verificationMethod: [...e.keys, ...(e.otherKeys ?? [])].map(modelMethod),
        assertionMethod: e.keys,
      }
      const bytes = Buffer.from(JSON.stringify(doc), 'utf8')
      const hash = sha(bytes)
      blobs.set(hash, { sha256: hash, bytes, size: bytes.length })
      const url = `https://${e.did.replace(/^did:web:/, '')}/.well-known/did.json`
      const fetched = e.didDocumentFetchedAtBlock ?? v.from
      const key = `${url}|${fetched}|${hash}`
      let held = artifactOf.get(key)
      if (!held) {
        held = String(artifactId++)
        artifactOf.set(key, held)
        artifacts.push({
          id: held,
          url,
          kind: 'DID_DOCUMENT',
          fetched_height: String(fetched),
          final_url: null,
          content_type: 'application/json',
          blob_sha256: hash,
          error: null,
        })
      }
      artifact = held
    }
    evalRows.push({
      did: e.did,
      valid_from: String(v.from),
      valid_to: v.to === null ? null : String(v.to),
      did_document_fetched_height: e.didDocumentFetchedAtBlock === null ? null : String(e.didDocumentFetchedAtBlock),
      did_document_artifact_id: artifact,
      did_document_error: e.didDocumentError,
      services: jsonOf(e.services),
    })
    e.presentations.forEach((p, ord) => {
      vps.push({
        did: e.did,
        eval_from: String(v.from),
        ord,
        service_id: p.serviceId,
        endpoint: p.endpoint,
        artifact_id: null,
        fetched: p.fetched,
        signature_valid: p.signatureValid,
        error: p.error,
        detail: jsonOf({
          fetchedAtBlock: fetchOf(clockOf, e, p).fetchedAtBlock,
          fetchedAtTime: fetchOf(clockOf, e, p).fetchedAtTime?.toString() ?? null,
          credentialIds: presentedIds(e, p),
          notYetValid: (p.notYetValid ?? []).map((n) => ({
            id: n.id,
            digestSri: digestSriOf(n.id ?? ''),
            validFromNs: ns(n.validFrom),
            vtjscUrl: n.vtjscUrl ?? null,
          })),
          proofKeys:
            p.fetched && p.signatureValid === true
              ? (p.proofKeys ?? [{ verificationMethod: `${e.did}#k1`, key: `${e.did}#k1` }]).map(keyOfModel)
              : null,
        }),
      })
    })
    e.credentials.forEach((c, ord) => {
      creds.push({
        did: e.did,
        eval_from: String(v.from),
        ord,
        identity_sha256: identityOf(c),
        credential_id: c.id,
        format: c.container,
        issuer_did: c.issuerDid,
        subject_id: c.subjectId,
        vtjsc_url: c.vtjscUrl,
        valid_from_ns: ns(c.validFrom),
        valid_until_ns: ns(c.validUntil),
        claims: jsonOf(c.claims),
        digest_sha384: c.digests ? b64(c.digests.sha384) : null,
        digest_sha512: c.digests ? b64(c.digests.sha512) : null,
        linked_vp_ords: e.presentations.flatMap((p, i) => (p.credentialKeys.includes(c.key) ? [i] : [])),
        proof_valid: c.proof.ok,
        proof_error: null,
        proof_method: c.proof.verificationMethod,
        proof_key: c.proof.key === null ? null : modelDigest(c.proof.key),
        proof_keys: c.proof.keys ? jsonOf(c.proof.keys.map(keyOfModel)) : null,
        vtjsc_schema_id: storedSchemaOf(stateAt(v.from), vprId, c),
        unlisted: c.unlisted === undefined || c.unlisted === null ? null : jsonOf(c.unlisted),
        detail: jsonOf({
          document: documentOf(c),
          digestSri: digestSriOf(identityOf(c)),
          datesValid: c.datesValid ?? true,
          validFromNs: ns(c.validFrom),
          validUntilNs: ns(c.validUntil),
        }),
      })
      const own = e.presentations.filter(
        (p) =>
          p.credentialKeys.includes(c.key) &&
          p.fetched &&
          p.signatureValid === true &&
          SELF_PRESENTATION.test(p.serviceId)
      )
      if (own.length > 0 && c.vtjscUrl !== null) {
        const schemaId = storedSchemaOf(stateAt(v.from), vprId, c)
        const unlisted = c.unlisted ?? null
        const ends: (bigint | null)[] = own.map((p) => {
          const dates = (p.proofKeys ?? []).flatMap((k) => [k.expires, k.revoked]).flatMap((d) => (d ? [ns(d)] : []))
          return dates.map((d) => BigInt(d as string)).sort((a, b) => (a < b ? -1 : 1))[0] ?? null
        })
        const key = [c.vtjscUrl, schemaId, e.did, v.from, unlisted !== null, unlisted?.schemaId ?? null].join('|')
        const held = presented.get(key)
        if (held) ends.push(held.keys_end_ns === null ? null : BigInt(held.keys_end_ns as string))
        const end = ends.includes(null) ? null : (ends as bigint[]).sort((a, b) => (a < b ? 1 : -1))[0]
        presented.set(key, {
          url: c.vtjscUrl,
          schema_id: schemaId,
          did: e.did,
          eval_from: String(v.from),
          unlisted: unlisted !== null,
          unlisted_schema_id: unlisted?.schemaId ?? null,
          keys_end_ns: end === null ? null : String(end),
        })
      }
      if (c.issuerDid !== null) {
        issuers.set(`${c.issuerDid}|${e.did}|${v.from}`, {
          issuer_did: c.issuerDid,
          did: e.did,
          eval_from: String(v.from),
        })
      }
    })
  }
  await insertAll(db, 'resolver_blob', [...blobs.values()])
  await insertAll(db, 'resolver_artifact', artifacts)
  await insertAll(db, 'did_evaluation_v', evalRows)
  await insertAll(db, 'did_linked_vp', vps)
  await insertAll(db, 'did_credential', creds)
  await insertAll(db, 'resolver_presented_vtjsc', [...presented.values()])
  await insertAll(db, 'resolver_issuer_did', [...issuers.values()])
  await insertAll(
    db,
    'vtjsc_record_v',
    versions(snaps, (s) => {
      const m = new Map<string, { row: Row }>()
      for (const r of s.vtjsc) {
        const stored = (({ vprSchemaId, listedFrom }) => ({
          vpr_schema_id: vprSchemaId === null ? null : String(vprSchemaId),
          listed_from: jsonOf(listedFrom),
        }))(storedVtjsc(s, vprId, r))
        m.set(r.url, {
          row: {
            url: r.url,
            artifact_id: null,
            resolves: r.resolves,
            error: null,
            vpr_ref: r.vprRef,
            ...stored,
            digest_sri: r.digestSri,
            signer_did: r.signerDid,
            proof_valid: r.proof.ok,
            proof_error: null,
            proof_method: r.proof.verificationMethod,
            proof_key: r.proof.key === null ? null : modelDigest(r.proof.key),
            proof_keys: r.proof.keys ? jsonOf(r.proof.keys.map(keyOfModel)) : null,
            detail: jsonOf({}),
          },
        })
      }
      return m
    }).map(stamp)
  )
  void nsAt
}

interface Live {
  name: string
  db: Knex
  timeline: Timeline
  node: BenNode
  // tables of the seeded state; the others (envelopes, indexer state, migrations) survive a re-seed
  seeded: string[]
}

const worlds = new Map<Api, Live>()

async function seededTables(db: Knex): Promise<string[]> {
  const rows = (
    await db.raw(
      `SELECT c.relname AS name FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
       WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND NOT c.relispartition ORDER BY 1`
    )
  ).rows as { name: string }[]
  const out: string[] = []
  for (const { name } of rows) {
    if (KEEP.test(name)) continue
    if ((await db(name).first()) === undefined) out.push(name)
  }
  return out
}

const KEEP = /^(knex_|indexer_state$|resolver_envelope)/

// The envelopes of one snapshot: its events and fetches against the state of the block before, over the tables
async function recordSnapshot(db: Knex, snap: Snapshot): Promise<void> {
  const sources = { events: snap.events, fetches: snap.fetches }
  await db.transaction(async (trx) => {
    const cur = await openState(trx as unknown as Trx, snap.height, { beyondProcessed: true })
    let before = null
    try {
      const p = await openState(trx as unknown as Trx, snap.height - 1)
      before = sqlView(trx as unknown as Trx, p.point, p.context)
    } catch (error) {
      if (!(error instanceof RangeError)) throw error
    }
    const record = await recordBlock(before, sqlView(trx as unknown as Trx, cur.point, cur.context), sources)
    await writeRecord(trx as unknown as Trx, snap.height, record)
  })
}

// One database per process and tag, named after the test database, so runs at the same time never drop each other's
export function worldDbName(tag: string): string {
  const prefix = String((getConfigForEnv('test').connection as { database?: string }).database ?? 'idx5_m8u3')
  return `${prefix}_${tag}_${process.pid}`.toLowerCase().replace(/[^a-z0-9_]/g, '_')
}

async function dropWorldDb(name: string): Promise<void> {
  const base = getConfigForEnv('test')
  const admin = knexFactory({
    ...base,
    connection: { ...(base.connection as object), database: 'postgres' },
    pool: { min: 0, max: 1 },
  })
  try {
    await admin.raw('DROP DATABASE IF EXISTS ?? WITH (FORCE)', [name])
  } finally {
    await admin.destroy()
  }
}

// The real API over a database named after `tag`, seeded with the timeline; the envelopes of every snapshot after
// the first are recorded as the applier would
export async function startWorldApi(timeline: Timeline, tag: string): Promise<Api> {
  const name = worldDbName(tag)
  await syncRecording(name, '', { to: 0 })
  const base = getConfigForEnv('test')
  const db = knexFactory({
    ...base,
    connection: { ...(base.connection as object), database: name },
    pool: { min: 0, max: 4 },
  })
  const own: Timeline = { ...timeline, snapshots: [...timeline.snapshots].sort((a, b) => a.height - b.height) }
  const live = {} as Live
  const node = await new BenNode().start()
  node.rule = (q) => ({
    status: 200,
    body: {
      accreditations: (own.snapshots[own.snapshots.length - 1]?.state.accreditations ?? [])
        .filter((a) => a.schemaId === q.schema_id)
        .map((a) => ({
          id: a.id,
          schema_id: a.schemaId,
          role: a.role,
          vs_id: a.vsId,
          validator_accreditation_id: a.validatorAccreditationId ?? '0',
          onboarding_state: a.onboardingState,
          effective_from: a.effectiveFrom,
          effective_until: a.effectiveUntil,
        })),
    },
  })
  try {
    live.seeded = await seededTables(db)
    await seedWorld(db, own)
    for (const snap of own.snapshots.slice(1)) await recordSnapshot(db, snap)
  } catch (error) {
    await db.destroy()
    await node.stop()
    throw error
  }
  Object.assign(live, { name, db, timeline: own, node })
  const log = process.env.IDX5_WORLD_LOG
    ? { debug() {}, info() {}, warn() {}, error: (m: string, d?: Record<string, unknown>) => {} }
    : undefined
  const api = await startApi(name, { log, proxy: node })
  const out: Api = {
    ...api,
    async close() {
      worlds.delete(out)
      await api.close()
      await node.stop()
      await db.destroy()
      if (!process.env.IDX5_WORLD_KEEP) await dropWorldDb(name)
    },
  }
  worlds.set(out, live)
  return out
}

// Processes one more block: the seeded state is rebuilt with the snapshot, its envelopes recorded, the streams told
export async function advance(api: Api, snapshot: Snapshot): Promise<void> {
  const w = worlds.get(api)
  if (!w) throw new Error('not a world of this helper')
  w.timeline.snapshots.push(snapshot)
  w.timeline.head = snapshot.height
  await w.db.transaction(async (trx) => {
    // TRUNCATE would lock out the readers of the live streams
    await trx.raw(w.seeded.map((t) => `DELETE FROM "${t}"`).join(';'))
    await seedWorld(trx, w.timeline)
    await recordSnapshot(trx, snapshot)
  })
  await notifyProcessed(w.name)
}
