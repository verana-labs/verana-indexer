import { encodeInt64 } from '../../core/encode'
import { toNs } from '../../core/types'
import { barredSql } from '../../modules/td/barred'
import { type VidHistoryRow, vidRowsOfVid, viewOfRow } from '../../modules/vs/vid_history'
import { atHeight, type Body, badRequest, notFound, type RouteCtx, responseTimeNs, upToHeight } from '../framework'
import { renderAnchorings } from './anchoring'
import { type Row, type VidRef, vidRefsAt } from './view'

const ANCHORED = ['CREDENTIAL_ANCHORING_DIGEST', 'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST']
const NO_DIGEST = 'CREDENTIAL_ANCHORING_NO_DIGEST'
const OPEN_VERIFIER = ['VERIFIER_ONBOARDING_MODE_OPEN', 'VERIFIER_ONBOARDING_MODE_CREDENTIAL']

const id = (v: unknown): string | null => (v === null || v === undefined ? null : encodeInt64(String(v)))

interface Acc {
  id: number
  vsId: number
  schemaId: number
  role: string
  deleted: boolean
  endReason: string | null
  effectiveFrom: bigint | null
  effectiveUntil: bigint | null
}

const accOf = (r: Row): Acc => ({
  id: Number(r.entry_id),
  vsId: Number(r.vs_id),
  schemaId: Number(r.schema_id),
  role: String(r.role),
  deleted: r.deleted === true,
  endReason: (r.end_reason as string | null) ?? null,
  effectiveFrom: r.effective_from === null ? null : toNs(r.effective_from as string),
  effectiveUntil: r.effective_until === null ? null : toNs(r.effective_until as string),
})

// Unrepaid slash or exclusion, of the participation or of the corporation that owns the entry
async function barred(ctx: RouteCtx, a: Acc): Promise<boolean> {
  const participation = await atHeight(ctx.db('participation_trust_deposit_v as p'), ctx.view, {
    alias: 'p',
    current: true,
  })
    .where({ 'p.vs_id': String(a.vsId), 'p.schema_id': String(a.schemaId), 'p.role': a.role })
    .whereRaw(barredSql('p'))
    .first('p.entry_id')
  if (participation) return true
  const owner = await atHeight(ctx.db('verifiable_service_v as s'), ctx.view, { alias: 's', current: true })
    .where('s.entry_id', String(a.vsId))
    .first('s.corporation_id')
  if (!owner) return false
  const deposit = await atHeight(ctx.db('trust_deposit_v as t'), ctx.view, { alias: 't', current: true })
    .where('t.entry_id', String(owner.corporation_id))
    .whereRaw(barredSql('t'))
    .first('t.entry_id')
  return deposit !== undefined
}

// accreditation_state of an entry at the response block, first matching row
async function stateOf(ctx: RouteCtx, a: Acc, timeNs: bigint): Promise<string> {
  if (a.deleted) return a.endReason ?? 'EXPIRED'
  if (a.effectiveFrom === null) return 'PENDING'
  if (a.effectiveUntil !== null && a.effectiveUntil <= timeNs) return 'EXPIRED'
  if (await barred(ctx, a)) return 'BARRED'
  return a.effectiveFrom > timeNs ? 'FUTURE' : 'ACTIVE'
}

const entryAt = (ctx: RouteCtx, vsId: bigint | number | string) =>
  atHeight(ctx.db('verifiable_service_v as s'), ctx.view, { alias: 's', current: true })
    .where('s.entry_id', String(vsId))
    .first('s.entry_id')

interface Match {
  row: VidHistoryRow
  current: boolean
}

// The rows that match an identifier at the response block: the DID lookup
async function matches(ctx: RouteCtx, vid: string, timeNs: bigint): Promise<Match[]> {
  const out: Match[] = []
  for (const row of await vidRowsOfVid(ctx.db, vid, ctx.height)) {
    const view = viewOfRow(row, ctx.height, timeNs)
    if (view.current) out.push({ row, current: true })
    else if (view.windowOpen) out.push({ row, current: false })
  }
  return out
}

interface Lookup {
  schemaId: bigint
  digest: string | undefined
  anchoring: string
}

// An identifier given to the method: the entry it names, 404 when none matches. Among several entries the one with an
// anchoring of the digest under the schema wins, else under NO_DIGEST the former match replaced first, else the
// current match.
async function entryOfVid(ctx: RouteCtx, vid: string, timeNs: bigint, input: Lookup): Promise<number> {
  const found = await matches(ctx, vid, timeNs)
  if (found.length === 0) throw notFound('no entry has that identifier')
  const entries = [...new Set(found.map((m) => m.row.vsId))]
  if (entries.length === 1) return entries[0]
  if (input.digest !== undefined) {
    const anchored = (await upToHeight(ctx.db('exchange_record_v as r'), 'r.valid_from', ctx.view)
      .where({ 'r.kind': 'ISSUANCE', 'r.credential_digest': input.digest, 'r.schema_id': input.schemaId.toString() })
      .whereIn('r.payer_vs_id', entries.map(String))
      .orderBy('r.entry_id')
      .first('r.payer_vs_id')) as Row | undefined
    if (anchored) return Number(anchored.payer_vs_id)
  }
  if (input.anchoring === NO_DIGEST) {
    const former = found
      .filter((m) => !m.current)
      .sort((a, b) => {
        const d = (a.row.replacedAt as bigint) - (b.row.replacedAt as bigint)
        return d < BigInt(0) ? -1 : d > BigInt(0) ? 1 : a.row.id - b.row.id
      })
    if (former.length > 0) return former[0].row.vsId
  }
  const current = found.filter((m) => m.current).map((m) => m.row.vsId)
  return Math.min(...(current.length > 0 ? current : entries))
}

const accreditationsOf = async (ctx: RouteCtx, vsId: number, schemaId: bigint, role: string): Promise<Acc[]> =>
  (
    (await atHeight(ctx.db('accreditation_v as a'), ctx.view, { alias: 'a', current: true })
      .where({ 'a.vs_id': String(vsId), 'a.schema_id': schemaId.toString(), 'a.role': role })
      .where('a.deleted', false)
      .orderBy('a.entry_id')
      .select('a.*')) as Row[]
  ).map(accOf)

// EX-QRY-3
export async function getReferences(ctx: RouteCtx): Promise<Body> {
  const p = ctx.params
  if ((p.issuer_vs_id === undefined) === (p.issuer_vid === undefined))
    throw badRequest('exactly one of issuer_vs_id and issuer_vid is required')
  const schema = (await atHeight(ctx.db('credential_schema_v as c'), ctx.view, { alias: 'c', current: true })
    .where('c.entry_id', (p.schema_id as bigint).toString())
    .first('c.credential_anchoring', 'c.verifier_onboarding_mode')) as Row | undefined
  if (!schema) throw notFound('no such credential schema')
  const anchoring = String(schema.credential_anchoring)
  const timeNs = await responseTimeNs(ctx)
  const input: Lookup = {
    schemaId: p.schema_id as bigint,
    digest: p.credential_digest as string | undefined,
    anchoring,
  }
  const named = async (vsId: bigint | undefined, vid: string | undefined): Promise<number | null> => {
    if (vsId !== undefined) {
      if (!(await entryAt(ctx, vsId))) throw notFound('no such verifiable service entry')
      return Number(vsId)
    }
    return vid === undefined ? null : entryOfVid(ctx, vid, timeNs, input)
  }
  const issuer = (await named(p.issuer_vs_id, p.issuer_vid)) as number
  const verifier = await named(p.verifier_vs_id, p.verifier_vid)

  // the earliest anchoring of the digest under the issuer entry and the schema
  const anchored =
    input.digest === undefined
      ? undefined
      : ((await upToHeight(ctx.db('exchange_record_v as r'), 'r.valid_from', ctx.view)
          .where({
            'r.kind': 'ISSUANCE',
            'r.credential_digest': input.digest,
            'r.payer_vs_id': String(issuer),
            'r.schema_id': input.schemaId.toString(),
          })
          .orderBy('r.entry_id')
          .first('r.*')) as Row | undefined)

  let accreditation: Acc | null = null
  let source = 'SERVICE_ENTRY'
  if (anchored && ANCHORED.includes(anchoring) && anchored.issuer_accreditation_id !== null) {
    const found = (await atHeight(ctx.db('accreditation_v as a'), ctx.view, { alias: 'a', current: true })
      .where('a.entry_id', String(anchored.issuer_accreditation_id))
      .where('a.deleted', false)
      .first('a.*')) as Row | undefined
    if (found) {
      accreditation = accOf(found)
      source = 'ANCHORED_ENTRY'
    }
  }
  if (accreditation === null) {
    const effective = (await accreditationsOf(ctx, issuer, input.schemaId, 'ISSUER')).filter(
      (a) => a.effectiveFrom !== null && a.effectiveFrom <= timeNs
    )
    let pick: Acc | null = null
    for (const a of effective) {
      if ((await stateOf(ctx, a, timeNs)) === 'ACTIVE') {
        pick = a
        break
      }
    }
    pick ??= effective[0] ?? null
    if (pick) {
      accreditation = pick
      source = 'EFFECTIVE_ENTRY'
    }
  }

  let verifierAccreditation: Acc | null = null
  let verifierSource: string | null = null
  if (verifier !== null) {
    for (const a of await accreditationsOf(ctx, verifier, input.schemaId, 'VERIFIER')) {
      if ((await stateOf(ctx, a, timeNs)) === 'ACTIVE') {
        verifierAccreditation = a
        verifierSource = 'ACTIVE_ENTRY'
        break
      }
    }
    if (verifierAccreditation === null && OPEN_VERIFIER.includes(String(schema.verifier_onboarding_mode)))
      verifierSource = 'SERVICE_ENTRY'
  }

  const refs = await vidRefsAt(
    ctx.db,
    [issuer, ...(verifier === null ? [] : [verifier])].map((vsId) => ({ vsId, height: ctx.height }))
  )
  const ref = (vsId: number | null): VidRef | null =>
    vsId === null ? null : (refs.get(`${vsId}@${ctx.height}`) ?? null)
  return {
    references: {
      schema_id: id(input.schemaId),
      credential_anchoring: anchoring,
      issuer: ref(issuer),
      issuer_accreditation_id: accreditation ? id(accreditation.id) : null,
      issuer_vs_id: accreditation ? null : id(issuer),
      issuer_reference_source: source,
      issuer_accreditation_state: accreditation ? await stateOf(ctx, accreditation, timeNs) : null,
      anchoring: anchored ? (await renderAnchorings(ctx, [anchored]))[0] : null,
      verifier: ref(verifier),
      verifier_accreditation_id: verifierAccreditation ? id(verifierAccreditation.id) : null,
      verifier_vs_id: verifierSource === 'SERVICE_ENTRY' && verifier !== null ? id(verifier) : null,
      verifier_reference_source: verifierSource,
    },
  }
}
