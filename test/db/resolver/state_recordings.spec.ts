import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import { loadRegistry } from '../../../src/core/registry'
import { blockTimeNs } from '../../../src/core/store/block_time'
import { toNs } from '../../../src/core/types'
import { flagsFromVersions } from '../../../src/modules/ac/derived'
import { createResolver } from '../../../src/resolver/eval'
import type {
  AcceptanceRow,
  AccreditationRole,
  AccreditationRow,
  AnchoringRow,
  DigestRow,
  EcosystemRow,
  IdentifierRow,
  SchemaRow,
} from '../../../src/resolver/eval/types'
import { evalContextAt, openState, SqlStateReader, statePointAt } from '../../../src/resolver/state'
import { syncEcsWhitelist } from '../../../src/resolver/whitelist'
import { replayRecordings } from '../../../src/scripts/replay'
import { M5B_DIR, M6_DIR } from '../../helper/recordings'
import { openTestDb, type TestDb } from '../core/harness'

// The SQL state reader against brute force over the raw rows of the chain tables, at several blocks of the m5b and m6
// recordings. The brute force reads whole tables into memory and applies the rules in plain code.

type Row = Record<string, unknown>

const ns = (v: unknown): bigint | null => (v === null || v === undefined ? null : toNs(v as string))
const positive = (v: unknown): boolean => /[1-9]/.test(String(v))
const idOf = (v: unknown): string => String(v)
const nul = (v: unknown): string | null => (v === null || v === undefined ? null : String(v))

async function all(db: Knex, table: string): Promise<Row[]> {
  return (await db(table).select('*')) as Row[]
}

const inForce = (rows: Row[], h: number): Row[] =>
  rows.filter((r) => Number(r.valid_from) <= h && (r.valid_to === null || Number(r.valid_to) > h))

interface Tables {
  vid: Row[]
  vs: Row[]
  schemas: Row[]
  ecosystems: Row[]
  ecoHistory: Row[]
  accreditations: Row[]
  ptd: Row[]
  td: Row[]
  digests: Row[]
  exchange: Row[]
  gfv: Row[]
  acceptance: Row[]
  corporations: Row[]
}

async function load(db: Knex): Promise<Tables> {
  return {
    vid: await all(db, 'vid_history'),
    vs: await all(db, 'verifiable_service_v'),
    schemas: await all(db, 'credential_schema_v'),
    ecosystems: await all(db, 'ecosystem_v'),
    ecoHistory: await all(db, 'ecosystem_vs_history'),
    accreditations: await all(db, 'accreditation_v'),
    ptd: await all(db, 'participation_trust_deposit_v'),
    td: await all(db, 'trust_deposit_v'),
    digests: await all(db, 'digest_v'),
    exchange: await all(db, 'exchange_record_v'),
    gfv: await all(db, 'governance_framework_version_v'),
    acceptance: await all(db, 'ecosystem_acceptance_v'),
    corporations: await all(db, 'corporation_v'),
  }
}

function expectedIdentifiers(t: Tables, vid: string, h: number): IdentifierRow[] {
  const owners = new Map(inForce(t.vs, h).map((r) => [idOf(r.entry_id), r]))
  return t.vid
    .filter((r) => r.vid === vid && Number(r.acquired_height) <= h)
    .sort(
      (a, b) =>
        Number(a.acquired_height) - Number(b.acquired_height) ||
        Number(a.vs_id) - Number(b.vs_id) ||
        Number(a.id) - Number(b.id)
    )
    .map((r) => {
      const replaced = r.replaced_height !== null && Number(r.replaced_height) <= h
      const next = t.vid
        .filter((n) => n.vs_id === r.vs_id && Number(n.id) > Number(r.id))
        .map((n) => Number(n.id))
        .sort((a, b) => a - b)[0]
      const owner = owners.get(idOf(r.vs_id)) as Row
      return {
        vsId: idOf(r.vs_id),
        corporationId: idOf(owner.corporation_id),
        vid,
        currentVid: String(owner.vid),
        acquiredAt: toNs(r.acquired_at as string),
        acquiredHeight: Number(r.acquired_height),
        replacedAt: replaced ? toNs(r.replaced_at as string) : null,
        replacedHeight: replaced ? Number(r.replaced_height) : null,
        replacedOrder: replaced ? BigInt(next ?? Number(r.id)) : null,
        transitionUntil: replaced ? toNs(r.transition_until as string) : null,
      }
    })
}

function expectedSchema(r: Row): SchemaRow {
  return {
    id: idOf(r.entry_id),
    ecosystemId: idOf(r.ecosystem_id),
    presentationMode: String(r.presentation_mode),
    credentialFormat: String(r.credential_format),
    credentialAnchoring: String(r.credential_anchoring),
    digestAlgorithm: String(r.digest_algorithm) === 'sha512' ? 'sha512' : 'sha384',
    issuerOnboardingMode: String(r.issuer_onboarding_mode),
    holderOnboardingMode: String(r.holder_onboarding_mode),
    jsonSchemaDigestSri: String(r.json_schema_digest_sri),
    ecsKind: (nul(r.ecs_kind) as SchemaRow['ecsKind']) ?? null,
  }
}

function expectedEcosystem(t: Tables, r: Row, h: number): EcosystemRow {
  const id = idOf(r.entry_id)
  return {
    id,
    vsId: idOf(r.vs_id),
    moves: t.ecoHistory
      .filter((m) => idOf(m.ecosystem_id) === id && m.until_height !== null && Number(m.until_height) <= h)
      .sort((a, b) => Number(a.from_height) - Number(b.from_height) || Number(a.id) - Number(b.id))
      .map((m) => ({
        formerVsId: idOf(m.vs_id),
        untilHeight: Number(m.until_height),
        until: ns(m.until_at) as bigint,
        transitionUntil: ns(m.transition_until),
      })),
  }
}

// What the walk of the validators meets first: an excluded participation or an excluded owner
function aboveKind(
  t: Tables,
  entry: Row,
  h: number
): { kind: 'PARTICIPATION' | 'CORPORATION'; at: NonNullable<AccreditationRow['excludedAboveAt']> } | null {
  const accs = new Map(inForce(t.accreditations, h).map((a) => [idOf(a.entry_id), a]))
  const owner = new Map(inForce(t.vs, h).map((r) => [idOf(r.entry_id), idOf(r.corporation_id)]))
  const ptd = inForce(t.ptd, h).filter((p) => p.deleted === false)
  const td = new Map(inForce(t.td, h).map((r) => [idOf(r.entry_id), r]))
  const seen = new Set<string>([idOf(entry.entry_id)])
  let next = nul(entry.validator_accreditation_id)
  while (next !== null && !seen.has(next)) {
    seen.add(next)
    const a = accs.get(next) as Row
    const p = ptd.find((x) => x.vs_id === a.vs_id && x.schema_id === a.schema_id && x.role === a.role)
    const at = {
      id: idOf(a.entry_id),
      vsId: idOf(a.vs_id),
      schemaId: idOf(a.schema_id),
      role: String(a.role) as AccreditationRole,
      corporationId: owner.get(idOf(a.vs_id)) as string,
    }
    if (p?.excluded === true) return { kind: 'PARTICIPATION', at }
    if (td.get(owner.get(idOf(a.vs_id)) as string)?.excluded === true) return { kind: 'CORPORATION', at }
    next = nul(a.validator_accreditation_id)
  }
  return null
}

async function expectedAccreditations(db: Knex, t: Tables, h: number, timeNs: bigint): Promise<AccreditationRow[]> {
  const rows = inForce(t.accreditations, h)
  const flags = await flagsFromVersions(
    db,
    rows.map((r) => Number(r.entry_id)),
    { height: h, timeNs }
  )
  return rows
    .sort((a, b) => Number(a.entry_id) - Number(b.entry_id))
    .map((r) => {
      const f = flags.get(Number(r.entry_id))
      const row: AccreditationRow = {
        id: idOf(r.entry_id),
        schemaId: idOf(r.schema_id),
        role: String(r.role) as AccreditationRole,
        vsId: idOf(r.vs_id),
        validatorAccreditationId: nul(r.validator_accreditation_id),
        effectiveFrom: ns(r.effective_from),
        effectiveUntil: ns(r.effective_until),
        recognized: f?.recognized === true,
        excludedAbove: f?.excluded_above === true,
        deleted: r.deleted === true,
        deletedAt: ns(r.deleted_at),
      }
      if (row.excludedAbove) {
        const above = aboveKind(t, r, h)
        if (above !== null) {
          row.excludedAboveKind = above.kind
          row.excludedAboveAt = above.at
        }
      }
      return row
    })
}

function expectedAcceptance(t: Tables, eco: string, corp: string, h: number, timeNs: bigint): AcceptanceRow | null {
  const e = inForce(t.ecosystems, h).find((r) => idOf(r.entry_id) === eco)
  if (!e || !inForce(t.corporations, h).some((c) => idOf(c.entry_id) === corp)) return null
  const owner = inForce(t.vs, h).find((r) => idOf(r.entry_id) === idOf(e.vs_id))
  const version = Number(e.active_version)
  const row = inForce(t.gfv, h).find((r) => idOf(r.ecosystem_id) === eco && Number(r.version) === version)
  const acc = inForce(t.acceptance, h).find((r) => idOf(r.ecosystem_id) === eco && idOf(r.corporation_id) === corp)
  const deadline = ns(row?.acceptance_deadline) ?? ns(e.acceptance_deadline)
  const isController = owner !== undefined && idOf(owner.corporation_id) === corp
  const accepted = acc !== undefined && Number(acc.version) === version
  const inGrace = acc !== undefined && !accepted && deadline !== null && timeNs < deadline
  return {
    outcome: accepted ? 'accepted' : inGrace ? 'in_grace' : 'not_accepted',
    isController,
    versionInForce: version,
    acceptedVersion: acc === undefined ? null : Number(acc.version),
    acceptanceDeadline: deadline,
  }
}

function expectedDigest(r: Row): DigestRow {
  return {
    id: idOf(r.entry_id),
    digest: String(r.digest),
    vsId: idOf(r.vs_id),
    schemaId: nul(r.schema_id),
    createdAt: toNs(r.created as string),
    revoked: ns(r.revoked),
    expires: ns(r.expires),
    deleted: r.deleted === true,
    deletedAt: ns(r.deleted_at),
    endReason: nul(r.end_reason),
  }
}

function expectedAnchorings(t: Tables, digest: string, h: number): AnchoringRow[] {
  return inForce(t.exchange, h)
    .filter((r) => r.kind === 'ISSUANCE' && r.credential_digest === digest)
    .sort((a, b) => Number(a.entry_id) - Number(b.entry_id))
    .map((r) => ({
      txHash: String(r.tx_hash),
      height: Number(r.height),
      time: toNs(r.time_ns as string),
      msgIndex: Number(r.msg_index),
      exchangeId: nul(r.exchange_id),
      payerVsId: idOf(r.payer_vs_id),
      schemaId: idOf(r.schema_id),
      digest,
      issuerAccreditationId: nul(r.issuer_accreditation_id),
      issuerVsId: nul(r.issuer_vs_id),
      credentialValidUntil: ns(r.credential_valid_until),
      digestEntryId: nul(r.digest_entry_id),
    }))
}

const byId = <T extends { id: string }>(rows: T[]): T[] => [...rows].sort((a, b) => Number(a.id) - Number(b.id))

interface Seen {
  identifiers: number
  formers: number
  accreditations: number
  recognized: number
  excludedAbove: number
  kinds: Set<string>
  excludedParticipations: number
  excludedCorporations: number
  outcomes: Set<string>
  digests: number
  anchorings: number
  deletedDigests: number
  participations: number
  deposits: number
  moves: number
  neverExpires: number
}

const fresh = (): Seen => ({
  identifiers: 0,
  formers: 0,
  accreditations: 0,
  recognized: 0,
  excludedAbove: 0,
  kinds: new Set(),
  excludedParticipations: 0,
  excludedCorporations: 0,
  outcomes: new Set(),
  digests: 0,
  anchorings: 0,
  deletedDigests: 0,
  participations: 0,
  deposits: 0,
  moves: 0,
  neverExpires: 0,
})

let seen: Seen = fresh()

async function verify(db: Knex, t: Tables, h: number, head: boolean): Promise<void> {
  const timeNs = (await blockTimeNs(db, h)) as bigint
  const reader = new SqlStateReader(db, { height: h, timeNs, head })
  const where = { h, head }

  // identifiers and entries: every string any row ever held, and ids that do not exist
  const vids = [...new Set(t.vid.map((r) => String(r.vid)))]
  for (const vid of [...vids, 'did:web:nobody.test']) {
    const want = expectedIdentifiers(t, vid, h)
    expect({ ...where, vid, rows: await reader.identifierRows(vid) }).toEqual({ ...where, vid, rows: want })
    seen.identifiers += want.length
    seen.formers += want.filter((r) => r.replacedAt !== null).length
  }
  for (const r of inForce(t.vs, h)) {
    expect({ ...where, entry: await reader.entry(idOf(r.entry_id)) }).toEqual({
      ...where,
      entry: { vsId: idOf(r.entry_id), corporationId: idOf(r.corporation_id), currentVid: String(r.vid) },
    })
  }
  expect(await reader.entry('9999999')).toBeNull()

  // schemas and ecosystems
  for (const r of inForce(t.schemas, h)) {
    expect({ ...where, schema: await reader.schema(idOf(r.entry_id)) }).toEqual({
      ...where,
      schema: expectedSchema(r),
    })
  }
  expect(await reader.schema('9999999')).toBeNull()
  for (const r of inForce(t.ecosystems, h)) {
    const want = expectedEcosystem(t, r, h)
    seen.moves += want.moves.length
    expect({ ...where, ecosystem: await reader.ecosystem(want.id) }).toEqual({ ...where, ecosystem: want })
  }
  expect(await reader.ecosystem('9999999')).toBeNull()

  // accreditations, one by one and by entry, schema and role
  const accs = await expectedAccreditations(db, t, h, timeNs)
  for (const a of accs) {
    expect({ ...where, accreditation: await reader.accreditation(a.id) }).toEqual({ ...where, accreditation: a })
    seen.accreditations++
    if (a.recognized) seen.recognized++
    if (a.excludedAbove) seen.excludedAbove++
    if (a.excludedAboveKind) seen.kinds.add(a.excludedAboveKind)
  }
  expect(await reader.accreditation('9999999')).toBeNull()
  const groups = new Map<string, AccreditationRow[]>()
  for (const a of accs) groups.set(`${a.schemaId}|${a.role}`, [...(groups.get(`${a.schemaId}|${a.role}`) ?? []), a])
  for (const [key, rows] of groups) {
    const [schemaId, role] = key.split('|')
    const vsIds = [...new Set(rows.map((r) => r.vsId))]
    expect({
      ...where,
      key,
      got: await reader.accreditationsOf([...vsIds, '9999999'], schemaId, role as AccreditationRole),
    }).toEqual({
      ...where,
      key,
      got: byId(rows),
    })
  }

  // exclusions
  const ptd = inForce(t.ptd, h)
  for (const p of ptd.filter((x) => x.deleted === false)) {
    const got = await reader.participationExcluded(
      idOf(p.vs_id),
      idOf(p.schema_id),
      String(p.role) as AccreditationRole
    )
    expect({ ...where, p: `${p.vs_id}/${p.schema_id}/${p.role}`, got }).toEqual({
      ...where,
      p: `${p.vs_id}/${p.schema_id}/${p.role}`,
      got: p.excluded === true,
    })
    if (p.excluded === true) seen.excludedParticipations++
  }
  expect(await reader.participationExcluded('9999999', '1', 'ISSUER')).toBe(false)
  for (const d of inForce(t.td, h)) {
    expect({ ...where, corp: idOf(d.entry_id), got: await reader.corporationExcluded(idOf(d.entry_id)) }).toEqual({
      ...where,
      corp: idOf(d.entry_id),
      got: d.excluded === true,
    })
    if (d.excluded === true) seen.excludedCorporations++
    const summary = await reader.depositOf(idOf(d.entry_id))
    expect(summary).toEqual({
      corporationId: idOf(d.entry_id),
      tu: String(d.tu),
      fiatCost: String(d.fiat_cost),
      unrepaidSlash: String(d.unrepaid_slash),
      unrepaidFiat: String(d.unrepaid_fiat),
      slashCount: Number(d.slash_count),
      excluded: d.excluded === true,
      barred: d.excluded === true || positive(d.unrepaid_slash),
    })
    seen.deposits++
  }
  expect(await reader.corporationExcluded('9999999')).toBe(false)
  const keys = new Set(ptd.map((p) => `${p.vs_id}|${p.schema_id}|${p.role}`))
  for (const key of keys) {
    const [vs, schema, role] = key.split('|')
    const rows = ptd
      .filter((p) => `${p.vs_id}|${p.schema_id}|${p.role}` === key)
      .sort((a, b) => Number(a.deleted) - Number(b.deleted) || Number(b.entry_id) - Number(a.entry_id))
    const want = rows[0]
    const got = await reader.participationOf(vs, schema, role as AccreditationRole)
    expect({ ...where, key, got }).toEqual({
      ...where,
      key,
      got: {
        vsId: vs,
        schemaId: schema,
        role,
        tu: String(want.tu),
        fiatCost: String(want.fiat_cost),
        unrepaidSlash: String(want.unrepaid_slash),
        unrepaidFiat: String(want.unrepaid_fiat),
        slashCount: Number(want.slash_count),
        excluded: want.excluded === true,
        barred: want.excluded === true || positive(want.unrepaid_slash),
        accreditationIds: ((want.accreditation_ids as unknown[]) ?? []).map(String),
        deleted: want.deleted === true,
        endReason: nul(want.end_reason),
      },
    })
    seen.participations++
  }

  // Check Acceptance of every corporation for every ecosystem
  for (const e of inForce(t.ecosystems, h)) {
    for (const c of inForce(t.corporations, h)) {
      const want = expectedAcceptance(t, idOf(e.entry_id), idOf(c.entry_id), h, timeNs) as AcceptanceRow
      const got = await reader.acceptance(idOf(e.entry_id), idOf(c.entry_id))
      expect({ ...where, eco: idOf(e.entry_id), corp: idOf(c.entry_id), got }).toEqual({
        ...where,
        eco: idOf(e.entry_id),
        corp: idOf(c.entry_id),
        got: want,
      })
      seen.outcomes.add(want.outcome)
    }
  }

  // digests and their anchorings
  const digests = inForce(t.digests, h)
  for (const d of digests) {
    expect({ ...where, digest: await reader.digestRow(idOf(d.entry_id)) }).toEqual({
      ...where,
      digest: expectedDigest(d),
    })
    seen.digests++
    if (d.expires === null) seen.neverExpires++
    if (d.deleted === true) seen.deletedDigests++
  }
  expect(await reader.digestRow('9999999')).toBeNull()
  const texts = new Set([
    ...digests.map((d) => String(d.digest)),
    ...inForce(t.exchange, h).flatMap((r) => (r.credential_digest === null ? [] : [String(r.credential_digest)])),
  ])
  for (const digest of texts) {
    const want = expectedAnchorings(t, digest, h)
    expect({ ...where, digest, got: await reader.anchorings(digest) }).toEqual({ ...where, digest, got: want })
    seen.anchorings += want.length
  }
  expect(await reader.anchorings('AAAA')).toEqual([])
}

// Rows of a versioned table copied to a new version from `height`, with some columns replaced
async function newVersion(db: Knex, table: string, entryId: string, height: number, set: Record<string, unknown>) {
  const { rows } = (await db.raw(
    'SELECT column_name FROM information_schema.columns WHERE table_name = ? AND table_schema = current_schema() ORDER BY ordinal_position',
    [table]
  )) as { rows: { column_name: string }[] }
  const names = rows.map((r) => r.column_name)
  const own = { valid_from: String(height), valid_to: null, ...set }
  const values: unknown[] = []
  const select = names
    .map((n) => {
      if (!(n in own)) return `"${n}"`
      values.push((own as Record<string, unknown>)[n])
      return '?'
    })
    .join(', ')
  await db.raw(
    `INSERT INTO ${table} (${names.map((n) => `"${n}"`).join(', ')}) SELECT ${select} FROM ${table} WHERE entry_id = ? AND valid_to IS NULL`,
    [...values, entryId]
  )
  await db(table)
    .where('entry_id', entryId)
    .whereNull('valid_to')
    .where('valid_from', '<', String(height))
    .update({ valid_to: String(height) })
}

interface Planted {
  heights: number[]
}

// What the recordings lack: an identifier that rotated and one taken over after its window, an ecosystem that moved, an
// excluded participation above an entry, a grace period, a digest that never ends
async function plant(db: Knex, first: number, last: number): Promise<Planted> {
  const time = async (h: number): Promise<string> => String((await blockTimeNs(db, h)) as bigint)
  const at = first + Math.floor((last - first) * 0.6)
  const heights = [at - 1, at, at + 2, at + 7, at + 12]
  const services = (await db('verifiable_service_v')
    .whereNull('valid_to')
    .orderBy('entry_id')
    .select('entry_id', 'vid', 'valid_from')) as Row[]
  const rotated = services.find((r) => Number(r.valid_from) < at)
  const other = services.find((r) => r !== rotated && Number(r.valid_from) < at)
  if (rotated) {
    const id = idOf(rotated.entry_id)
    await newVersion(db, 'verifiable_service_v', id, at, { vid: 'did:web:rotated.test' })
    await db('vid_history')
      .where('vs_id', id)
      .whereNull('replaced_at')
      .update({
        replaced_at: await time(at),
        replaced_height: String(at),
        transition_until: await time(at + 5),
      })
    await db('vid_history').insert({
      vs_id: id,
      vid: 'did:web:rotated.test',
      acquired_at: await time(at),
      acquired_height: String(at),
    })
    if (other) {
      const o = idOf(other.entry_id)
      await newVersion(db, 'verifiable_service_v', o, at + 10, { vid: String(rotated.vid) })
      await db('vid_history')
        .where('vs_id', o)
        .whereNull('replaced_at')
        .update({
          replaced_at: await time(at + 10),
          replaced_height: String(at + 10),
          transition_until: await time(at + 15),
        })
      await db('vid_history').insert({
        vs_id: o,
        vid: String(rotated.vid),
        acquired_at: await time(at + 10),
        acquired_height: String(at + 10),
      })
    }
  }
  const eco = (await db('ecosystem_v').whereNull('valid_to').orderBy('entry_id').first()) as Row | undefined
  if (eco && other) {
    await newVersion(db, 'ecosystem_v', idOf(eco.entry_id), at, { vs_id: idOf(other.entry_id) })
    await db('ecosystem_vs_history')
      .where('ecosystem_id', idOf(eco.entry_id))
      .whereNull('until_at')
      .update({
        until_at: await time(at),
        until_height: String(at),
        transition_until: await time(at + 5),
      })
    await db('ecosystem_vs_history').insert({
      ecosystem_id: idOf(eco.entry_id),
      vs_id: idOf(other.entry_id),
      from_at: await time(at),
      from_height: String(at),
    })
  }
  const accs = (await db('accreditation_v').whereNull('valid_to').whereNotNull('validator_accreditation_id')) as Row[]
  const parent = accs
    .map((a) => accs.find((v) => idOf(v.entry_id) === idOf(a.validator_accreditation_id)))
    .find((v) => v)
  if (parent) {
    await db('participation_trust_deposit_v')
      .where({ vs_id: parent.vs_id, schema_id: parent.schema_id, role: parent.role, deleted: false })
      .whereNull('valid_to')
      .update({ excluded: true })
  }
  await db('ecosystem_v')
    .whereNull('valid_to')
    .update({
      active_version: db.raw('active_version + 1'),
      acceptance_deadline: String(BigInt(await time(last)) + BigInt(10) ** BigInt(15)),
    })
  const digest = (await db('digest_v')
    .whereNull('valid_to')
    .whereNotNull('expires')
    .orderBy('entry_id')
    .first('entry_id')) as Row | undefined
  if (digest) await db('digest_v').where('entry_id', idOf(digest.entry_id)).update({ expires: null })
  return { heights }
}

// Heights spread over the processed blocks, the first and the last among them
const spread = (first: number, last: number, n: number): number[] => {
  const out = new Set<number>([first, last])
  for (let i = 1; i < n; i++) out.add(first + Math.floor(((last - first) * i) / n))
  return [...out].sort((a, b) => a - b)
}

describe.each([
  ['m5b', M5B_DIR],
  ['m6', M6_DIR],
])('the SQL state reader over the %s recording', (name, dir) => {
  let t: TestDb
  let tables: Tables
  let first = 0
  let last = 0

  beforeAll(async () => {
    seen = fresh()
    const registry = await loadRegistry()
    t = await openTestDb({}, [...registry.entities.values()].flat())
    const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))
    const results = await replayRecordings({ db: t.db, registry, files })
    if (results.some((r) => r.status !== 'done'))
      throw new Error(`the replay did not finish: ${JSON.stringify(results)}`)
    tables = await load(t.db)
    first = Number(((await t.db('segments').min('initial_height as h').first()) as { h: string }).h)
    last = Number(
      ((await t.db('indexer_state').first('processed_height')) as { processed_height: string }).processed_height
    )
  }, 900_000)
  afterAll(async () => {
    await t?.close()
  })

  test('every answer at several past blocks is the brute-force answer', async () => {
    for (const h of spread(first, last, 9)) await verify(t.db, tables, h, false)
  }, 900_000)

  test('at the last processed block the head shortcut answers the same', async () => {
    await verify(t.db, tables, last, true)
    await verify(t.db, tables, last, false)
  }, 900_000)

  test('the recording exercises what the reader reads', () => {
    expect(seen.identifiers).toBeGreaterThan(0)
    expect(seen.accreditations).toBeGreaterThan(0)
    if (name === 'm5b') {
      expect(seen.recognized).toBeGreaterThan(0)
      expect(seen.excludedAbove).toBeGreaterThan(0)
      expect(seen.participations).toBeGreaterThan(0)
      expect(seen.deposits).toBeGreaterThan(0)
    }
    if (name === 'm6') {
      expect(seen.digests).toBeGreaterThan(0)
      expect(seen.anchorings).toBeGreaterThan(0)
    }
  })
  test('the point of a block: the last processed one is the head, a block beyond is refused unless the caller is applying it', async () => {
    const head = await statePointAt(t.db)
    expect(head).toEqual({ height: last, timeNs: await blockTimeNs(t.db, last), head: true })
    expect((await statePointAt(t.db, first)).head).toBe(false)
    await expect(statePointAt(t.db, last + 1)).rejects.toThrow(RangeError)
    await expect(statePointAt(t.db, first - 1)).rejects.toThrow(RangeError)
    await t.db('indexer_state').update({ processed_height: String(last - 1) })
    try {
      await expect(statePointAt(t.db, last)).rejects.toThrow(RangeError)
      expect(await statePointAt(t.db, last, { beyondProcessed: true })).toEqual({
        height: last,
        timeNs: await blockTimeNs(t.db, last),
        head: false,
      })
      await t.db('indexer_state').update({ chain_applied_height: String(last - 2) })
      expect((await statePointAt(t.db)).head).toBe(false)
    } finally {
      await t.db('indexer_state').update({ processed_height: String(last), chain_applied_height: String(last) })
    }
  })

  test('the context carries the indexed VPR, the history flag and the ids in force at the block from the version in force there', async () => {
    await t.db('indexer_state').update({ vpr_id: '7', history_complete: true })
    const late = (ids: string[]) => ids.map((id) => ({ id, listed: '9999-12-31T23:59:59Z' }))
    // two Ecosystem entries of the test, created at time 1 and present from the first block; id 99 has none
    for (const id of ['9001', '9002'])
      await t.db('ecosystem_v').insert({
        entry_id: id,
        valid_from: String(first),
        id,
        vs_id: '1',
        created: '1',
        archived: false,
        language: 'en',
        active_version: 1,
        modified: '1',
      })
    try {
      await syncEcsWhitelist(t.db, late(['9001', '99']), first)
      await syncEcsWhitelist(t.db, late(['9001', '9002', '99']), last)
      const early = await evalContextAt(t.db, await statePointAt(t.db, first))
      expect(early).toEqual({
        vprId: '7',
        height: first,
        time: await blockTimeNs(t.db, first),
        ecsWhitelist: ['9001'],
        historyComplete: true,
      })
      expect((await openState(t.db)).context.ecsWhitelist).toEqual(['9001', '9002'])
    } finally {
      await t.db('ecosystem_v').whereIn('entry_id', ['9001', '9002']).delete()
    }
    await t.db('ecs_whitelist_version').delete()
    await t.db('indexer_state').update({ vpr_id: '7', history_complete: false })
    const stored = (await openState(t.db)).context
    expect([stored.vprId, stored.ecsWhitelist, stored.historyComplete]).toEqual(['7', [], false])
    // null only before the first commit is written: the first segment says both
    await t.db('indexer_state').update({ vpr_id: null, history_complete: false })
    const [segment] = await t.db('segments').orderBy('seq')
    for (const kind of ['EXPORTED', 'FIRST']) {
      await t.db('segments').where('seq', segment.seq).update({ kind })
      const bare = (await openState(t.db)).context
      expect([bare.vprId, bare.historyComplete]).toEqual([segment.vpr_id, kind === 'FIRST'])
    }
  })

  test('the evaluator resolves an identifier over the reader, at the head and at a past block', async () => {
    const vs = (await t.db('verifiable_service_v').whereNull('valid_to').orderBy('entry_id').first()) as Row
    for (const h of [last, first + Math.floor((last - first) / 2)]) {
      const owner = (await t.db('vid_history').where('vs_id', String(vs.entry_id)).first()) as Row
      const { reader, context } = await openState(t.db, h)
      const out = await createResolver(reader, context).resolve({ did: String(owner.vid), evidence: true })
      expect(out.kind).toBe('ok')
      if (out.kind !== 'ok') return
      expect(out.body).toMatchObject({ did: owner.vid, vsId: idOf(vs.entry_id), evaluatedAtBlock: String(h) })
      expect((await createResolver(reader, context).resolve({ did: 'did:web:nobody.test' })).kind).toBe('not_found')
    }
  })

  test('what the recordings lack, planted in the rows: rotations, a move, an excluded ancestor, a grace period, no end', async () => {
    seen = fresh()
    const planted = await plant(t.db, first, last)
    tables = await load(t.db)
    for (const h of [...planted.heights, last]) await verify(t.db, tables, h, false)
    expect(seen.formers).toBeGreaterThan(0)
    expect(seen.moves).toBeGreaterThan(0)
    expect(seen.outcomes.has('in_grace')).toBe(true)
    if (name === 'm5b') expect(seen.kinds.has('PARTICIPATION')).toBe(true)
    if (name === 'm6') expect(seen.neverExpires).toBeGreaterThan(0)
  }, 900_000)
})
