import { ACCREDITATION_ROLES } from '../../modules/ac/roles'
import { decimalOf, scaledOf } from '../../modules/td/decimal'
import { fiatValue } from '../../modules/td/rounding'
import { applyIdPage, atHeight, type Body, notFound, type RouteCtx } from '../framework'
import { acceptancesOf } from '../governance-framework/acceptance'
import { inForce, schemaIn } from '../participants/live'
import { enrich, trustRequestOf } from '../trust'
import { liveBarsAt } from '../trust-deposit/bar_rows'
import { renderBars } from '../trust-deposit/bars'
import { pegOf, type Row } from '../trust-deposit/ledger'
import { renderSummaries, tdAt } from '../trust-deposit/td_rows'
import { depositsAt, renderDeposits } from '../trust-deposit/view'

const rank = (role: string): number => ACCREDITATION_ROLES.indexOf(role as (typeof ACCREDITATION_ROLES)[number])

// The party corporations of an ecosystem with the filters applied, as a subquery of `corporation_id`
function partiesQuery(ctx: RouteCtx, ecosystem: string, controller: string): { text: string; bindings: string[] } {
  const p = ctx.params
  const [a, d, c, s] = ['a', 'p', 'c', 's'].map((alias) => inForce(ctx.view, alias))
  const onA = schemaIn(ctx.view, [ecosystem])('a')
  const onD = schemaIn(ctx.view, [ecosystem])('p')
  const where: string[] = ['s.corporation_id <> ?']
  const filters: (string | number)[] = []
  if (p.schema_id !== undefined) {
    where.push('h.schema_id = ?')
    filters.push(String(p.schema_id))
  }
  if (p.role !== undefined) {
    where.push('h.role = ?')
    filters.push(p.role)
  }
  if (p.barred !== undefined) {
    const b = inForce(ctx.view, 'b')
    where.push(
      `${p.barred ? '' : 'NOT '}EXISTS (SELECT 1 FROM ecosystem_bar_v b WHERE ${b.text} AND b.deleted = false AND b.ecosystem_id = ? AND b.corporation_id = s.corporation_id)`
    )
    filters.push(...b.bindings, ecosystem)
  }
  if (p.excluded !== undefined) {
    const [x, y, z] = ['x', 'y', 'z'].map((alias) => inForce(ctx.view, alias))
    where.push(
      `${p.excluded ? '' : 'NOT '}EXISTS (SELECT 1 FROM participation_trust_deposit_v x` +
        ` JOIN verifiable_service_v y ON y.entry_id = x.vs_id AND ${y.text}` +
        ` JOIN credential_schema_v z ON z.entry_id = x.schema_id AND ${z.text}` +
        ` WHERE ${x.text} AND x.deleted = false AND x.excluded AND z.ecosystem_id = ? AND y.corporation_id = s.corporation_id)`
    )
    filters.push(...y.bindings, ...z.bindings, ...x.bindings, ecosystem)
  }
  if (p.acceptance_pending !== undefined) {
    const [e, n] = ['e', 'n'].map((alias) => inForce(ctx.view, alias))
    where.push(
      `${p.acceptance_pending ? 'NOT ' : ''}EXISTS (SELECT 1 FROM ecosystem_acceptance_v n JOIN ecosystem_v e ON e.entry_id = n.ecosystem_id AND ${e.text}` +
        ` WHERE ${n.text} AND n.ecosystem_id = ? AND n.corporation_id = s.corporation_id AND n.version = e.active_version)`
    )
    filters.push(...e.bindings, ...n.bindings, ecosystem)
  }
  return {
    text:
      'SELECT DISTINCT s.corporation_id FROM (' +
      `SELECT a.vs_id, a.schema_id, a.role FROM accreditation_v a WHERE ${a.text} AND a.deleted = false AND ${onA.text}` +
      ` UNION SELECT p.vs_id, p.schema_id, p.role FROM participation_trust_deposit_v p WHERE ${d.text} AND p.deleted = false AND ${onD.text}` +
      `) h JOIN credential_schema_v c ON c.entry_id = h.schema_id AND ${c.text} AND c.ecosystem_id = ?` +
      ` JOIN verifiable_service_v s ON s.entry_id = h.vs_id AND ${s.text}` +
      ` WHERE ${where.join(' AND ')}`,
    bindings: [
      ...a.bindings,
      ...onA.bindings,
      ...d.bindings,
      ...onD.bindings,
      ...c.bindings,
      ecosystem,
      ...s.bindings,
      controller,
      ...filters,
    ].map(String),
  }
}

// The participants of the page: each corporation with its live participations under the ecosystem, its deposit, its bar
// and its acceptance
async function render(ctx: RouteCtx, ecosystem: string, corporations: string[]): Promise<Body[]> {
  if (corporations.length === 0) return []
  const owned = (await atHeight(ctx.db('corporation_v as v'), ctx.view, { alias: 'v', current: true })
    .join('verifiable_service_v as s', 's.entry_id', 'v.vs_id')
    .whereRaw('s.valid_from <= ? AND (s.valid_to IS NULL OR s.valid_to > ?)', [ctx.height, ctx.height])
    .whereIn('v.entry_id', corporations)
    .select('v.entry_id', 'v.vs_id', 's.vid')) as Row[]
  const own = new Map(owned.map((r) => [String(r.entry_id), r]))

  const deposits = (await depositsAt(ctx)
    .join(
      atHeight(ctx.db('verifiable_service_v as s'), ctx.view, { alias: 's', current: true })
        .whereIn('s.corporation_id', corporations)
        .select('s.entry_id as service', 's.corporation_id as owner')
        .as('o'),
      'o.service',
      'v.vs_id'
    )
    .whereIn(
      'v.schema_id',
      atHeight(ctx.db('credential_schema_v as c'), ctx.view, { alias: 'c', current: true })
        .where('c.ecosystem_id', ecosystem)
        .select('c.entry_id')
    )
    .where('v.deleted', false)
    .select('v.*', 'o.owner')) as Row[]
  deposits.sort(
    (x, y) =>
      Number(x.schema_id) - Number(y.schema_id) ||
      Number(x.vs_id) - Number(y.vs_id) ||
      rank(String(x.role)) - rank(String(y.role))
  )
  const summaries = await renderDeposits(ctx, deposits, { full: false })
  const byOwner = new Map<string, { rows: Row[]; items: Body[] }>()
  deposits.forEach((row, i) => {
    const entry = byOwner.get(String(row.owner)) ?? { rows: [], items: [] }
    entry.rows.push(row)
    entry.items.push(summaries[i])
    byOwner.set(String(row.owner), entry)
  })

  const tdRows = (await tdAt(ctx).whereIn('t.entry_id', corporations).select('t.*')) as Row[]
  const tds = new Map(tdRows.map((r, i) => [String(r.entry_id), i]))
  const tdBodies = await renderSummaries(ctx, tdRows)
  const barRows = (await liveBarsAt(ctx)
    .where('b.ecosystem_id', ecosystem)
    .whereIn('b.corporation_id', corporations)
    .select('b.*')) as Row[]
  const barBodies = await renderBars(ctx, barRows, false)
  const bars = new Map(barRows.map((r, i) => [String(r.corporation_id), barBodies[i]]))
  const acceptances = await acceptancesOf(ctx, ecosystem, corporations)
  const peg = await pegOf(ctx)

  return corporations.map((corporation) => {
    const entry = byOwner.get(corporation) ?? { rows: [], items: [] }
    const tu = entry.rows.reduce((sum, r) => sum + scaledOf(r.tu), BigInt(0))
    const own1 = own.get(corporation)
    const td = tds.get(corporation)
    return {
      corporation_id: corporation,
      vs_id: own1 ? String(own1.vs_id) : null,
      vid: own1 ? String(own1.vid) : null,
      participations: entry.items,
      tu: decimalOf(tu),
      fiat_value: fiatValue(decimalOf(tu), peg),
      trust_deposit: td === undefined ? null : tdBodies[td],
      ecosystem_bar: bars.get(corporation) ?? null,
      acceptance: acceptances.get(corporation) ?? null,
    }
  })
}

// ES-QRY-4: the parties of an ecosystem, the controller left out
export async function listParticipants(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const trust = trustRequestOf(ctx.params)
  const ecosystem = String(ctx.params.ecosystem_id)
  const owner = await atHeight(ctx.db('ecosystem_v as e'), ctx.view, { alias: 'e', current: true })
    .join('verifiable_service_v as k', 'k.entry_id', 'e.vs_id')
    .where('e.entry_id', ecosystem)
    .whereRaw('k.valid_from <= ? AND (k.valid_to IS NULL OR k.valid_to > ?)', [ctx.height, ctx.height])
    .first('k.corporation_id')
  if (!owner) throw notFound(`no ecosystem ${ecosystem}`)
  const parties = partiesQuery(ctx, ecosystem, String(owner.corporation_id))
  const page = (await applyIdPage(
    ctx.db.select('x.corporation_id').from(ctx.db.raw(`(${parties.text}) x`, parties.bindings)),
    ctx.page,
    'x.corporation_id'
  )) as Row[]
  const participants = await render(
    ctx,
    ecosystem,
    page.map((r) => String(r.corporation_id))
  )
  await enrich(
    ctx,
    participants.map((body) => ({ body, vsId: body.vs_id === null ? null : String(body.vs_id) })),
    { names: false, trust }
  )
  return { participants, block_height: String(ctx.height) }
}
