// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of live responses and recordings
// Live acceptance of the M4 methods against running services and a node
//   IDX5_LIVE_API=http://localhost:3001 IDX5_LIVE_NODE=http://<chain>:1317 IDX5_LIVE_M4_RECORDINGS=<seg1.jsonl.gz>[,<seg2.jsonl.gz>] \
//   [IDX5_LIVE_PARITY_FROM=<height>] jest --selectProjects replay test/replay/m4_live.spec.ts
// The recordings are those of the live chain (kit `chain.sh record`). The node holds only the state of its current
// chain: the parity checks run for the heights of the last recording (or from IDX5_LIVE_PARITY_FROM).
import { describe, expect, test } from '@jest/globals'
import { World } from '../spec/m4/_model'
import { loadChain, parseNs } from '../spec/m4/_recording'

const API = process.env.IDX5_LIVE_API
const NODE = process.env.IDX5_LIVE_NODE ?? ''
const RPC = process.env.IDX5_LIVE_RPC ?? ''
const PATHS = (process.env.IDX5_LIVE_M4_RECORDINGS ?? '').split(',').filter(Boolean)
const live = API && NODE && PATHS.length > 0 ? describe : describe.skip
const liveRpc = API && NODE && RPC && PATHS.length > 0 ? describe : describe.skip

jest.setTimeout(3_600_000)

interface Reply {
  status: number
  json: any
}

async function call(base: string, path: string, headers: Record<string, string>): Promise<Reply> {
  const res = await fetch(`${base}${path}`, { headers })
  const text = await res.text()
  let json: any
  try {
    json = JSON.parse(text)
  } catch {
    json = undefined
  }
  return { status: res.status, json }
}
const api = (path: string, h: number): Promise<Reply> => call(API as string, path, { 'At-Block-Height': String(h) })
const node = (path: string, h: number): Promise<Reply> => call(NODE, path, { 'x-cosmos-block-height': String(h) })
const out = (text: string) => process.stdout.write(`${text}\n`)

async function pmap<T, R>(items: T[], n: number, fn: (x: T) => Promise<R>): Promise<R[]> {
  const res: R[] = new Array(items.length)
  let i = 0
  await Promise.all(
    Array.from({ length: n }, async () => {
      while (i < items.length) {
        const k = i++
        res[k] = await fn(items[k])
      }
    })
  )
  return res
}

const coins = (v: any): string =>
  JSON.stringify(
    (v ?? [])
      .map((c: any) => ({ denom: c.denom, amount: String(c.amount) }))
      .sort((a: any, b: any) => (a.denom < b.denom ? -1 : 1))
  )
const tns = (v: any): string => (v === null || v === undefined || v === '' ? 'null' : String(parseNs(String(v))))
const dur = (v: any): string => (v === null || v === undefined || v === '' ? 'null' : String(v))
const zero = (v: any): string => (v === null || v === undefined || String(v) === '0' ? 'null' : String(v))

const FEE_EVENTS = new Set(['set_feegrant', 'revoke_feegrant', 'use_feegrant', 'update_feegrant', 'prune_feegrant'])
const chains = PATHS.map((p) => loadChain(p))
let w: World
let nodeFrom = 0
let last = 0
let probe: number[] = []

// Heights: delegation changes, expiry crossings, a sample, the segment edges and the tip; each with the block before
function heightsOf(): number[] {
  const set = new Set<number>([last])
  const add = (h: number) => {
    for (const d of [-1, 0]) if (h + d >= nodeFrom && h + d <= last) set.add(h + d)
  }
  for (const h of w.changeHeights) add(h)
  const times: { h: number; ns: bigint }[] = []
  for (const c of chains) for (const b of c.blocks) times.push({ h: b.height, ns: b.ns })
  const firstAt = (ns: bigint): number | null => times.find((t) => t.ns >= ns)?.h ?? null
  const expiries = new Set<string>()
  for (const r of w.da) if (r.expiration) expiries.add(r.expiration)
  for (const r of w.sp) {
    for (const t of r.terms.values) if (t.expiration) expiries.add(t.expiration)
  }
  for (const r of w.fg) {
    for (const t of r.terms.values) if (t.expiration) expiries.add(t.expiration)
  }
  for (const e of expiries) {
    const h = firstAt(parseNs(e))
    if (h !== null) add(h)
  }
  for (const t of times) if (t.h % 11 === 0) add(t.h)
  for (const c of chains)
    for (const b of c.blocks) if (b.txs.some((x) => x.events.some((e) => FEE_EVENTS.has(e.type)))) add(b.height)
  for (const c of chains) {
    add(c.initialHeight)
    set.add(c.initialHeight - 1)
  }
  return [...set].filter((h) => h >= nodeFrom && h <= last).sort((a, b) => a - b)
}

async function apiAll(path: string, field: string, h: number, query = ''): Promise<any[]> {
  const rows: any[] = []
  let max = ''
  for (;;) {
    const r = await api(`${path}?limit=1024${query ? `&${query}` : ''}${max}`, h)
    expect({ path, h, status: r.status }).toEqual({ path, h, status: 200 })
    rows.push(...r.json[field])
    if (r.json[field].length < 1024) return rows
    max = `&max_id=${r.json[field][r.json[field].length - 1].id}`
  }
}

live('M4 methods against the running services', () => {
  beforeAll(() => {
    w = new World(chains)
    last = w.lastHeight
    nodeFrom = Math.max(chains[chains.length - 1].initialHeight, Number(process.env.IDX5_LIVE_PARITY_FROM ?? 0))
    probe = heightsOf()
    out(
      `model over ${PATHS.length} recording(s), heights ${chains[0].initialHeight}-${last}, parity heights ${probe.length} from ${nodeFrom}`
    )
  })

  const corps = (h: number) => [...w.corps.values()].filter((c) => c.created_height <= h)

  test('DE-QRY-1 against /de/v1/authz/list, per corporation, at every probe height', async () => {
    const diffs: string[] = []
    let rowsSeen = 0
    for (const h of probe) {
      const rows = (await apiAll('/v5/delegation/delegate-authorizations', 'delegate_authorizations', h)).filter(
        (r) => !r.deleted
      )
      const byCorp = new Map<string, any[]>()
      for (const r of rows) byCorp.set(r.corporation_id, [...(byCorp.get(r.corporation_id) ?? []), r])
      await pmap(corps(h), 8, async (c) => {
        const x = await node(`/de/v1/authz/list?corporation_id=${c.id}&response_max_size=1024`, h)
        if (x.status !== 200) return void diffs.push(`h${h} corp ${c.id}: node ${x.status}`)
        const theirs = new Map<string, any>(x.json.delegate_authorizations.map((d: any) => [d.delegate, d]))
        const ours = new Map<string, any>((byCorp.get(c.id) ?? []).map((d) => [d.delegate, d]))
        for (const k of new Set([...theirs.keys(), ...ours.keys()])) {
          const a = ours.get(k)
          const n = theirs.get(k)
          if (!a || !n) {
            diffs.push(`h${h} corp ${c.id} ${k}: only ${a ? 'indexer' : 'node'}${a ? ` expired=${a.expired}` : ''}`)
            continue
          }
          rowsSeen++
          const f: [string, any, any][] = [
            ['msg_types', JSON.stringify(a.msg_types), JSON.stringify(n.msg_types)],
            ['spend_limit', coins(a.spend_limit), coins(n.spend_limit)],
            ['remaining_spend', coins(a.remaining_spend), coins(n.remaining_spend)],
            ['expiration', tns(a.expiration), tns(n.expiration)],
            ['period', dur(a.period), dur(n.period)],
            ['accepted_cgf_version', zero(a.accepted_cgf_version), zero(n.accepted_cgf_version)],
          ]
          for (const [name, p, q] of f)
            if (p !== q) diffs.push(`h${h} corp ${c.id} ${k} ${name}: indexer ${p} node ${q}`)
        }
      })
    }
    out(`DA parity: ${probe.length} heights, ${rowsSeen} rows compared, ${diffs.length} differences`)
    if (diffs.length) out(diffs.slice(0, 30).join('\n'))
    expect(diffs).toEqual([])
  })

  test('DE-QRY-5 against /de/v1/sponsorship/list, per sponsor, at every probe height', async () => {
    const diffs: string[] = []
    let rowsSeen = 0
    for (const h of probe) {
      const rows = (await apiAll('/v5/delegation/sponsorships', 'sponsorships', h)).filter((r) => !r.deleted)
      const bySponsor = new Map<string, any[]>()
      for (const r of rows)
        bySponsor.set(r.sponsor_corporation_id, [...(bySponsor.get(r.sponsor_corporation_id) ?? []), r])
      await pmap(corps(h), 8, async (c) => {
        const x = await node(`/de/v1/sponsorship/list?sponsor_corporation_id=${c.id}&response_max_size=1024`, h)
        if (x.status !== 200) return void diffs.push(`h${h} sponsor ${c.id}: node ${x.status}`)
        const theirs = new Map<string, any>(
          (x.json.sponsorships ?? []).map((s: any) => [s.sponsorship.sponsored_corporation_id, s])
        )
        const ours = new Map<string, any>((bySponsor.get(c.id) ?? []).map((s) => [s.sponsored_corporation_id, s]))
        for (const k of new Set([...theirs.keys(), ...ours.keys()])) {
          const a = ours.get(k)
          const l = theirs.get(k)
          if (!a || !l) {
            diffs.push(`h${h} sponsor ${c.id} -> ${k}: only ${a ? 'indexer' : 'node'}`)
            continue
          }
          rowsSeen++
          const n = l.sponsorship
          const f: [string, any, any][] = [
            ['msg_types', JSON.stringify(a.msg_types), JSON.stringify(n.msg_types ?? [])],
            ['spend_limit', coins(a.spend_limit), coins(n.spend_limit)],
            ['remaining_spend', coins(a.remaining_spend), coins(n.remaining_spend)],
            ['expiration', tns(a.expiration), tns(n.expiration)],
            ['period', dur(a.period), dur(n.period)],
            ['covers_fees', String(a.covers_fees), String(n.covers_fees ?? false)],
            ['fee_spend_limit', coins(a.fee_spend_limit), coins(n.fee_spend_limit)],
            ['created', tns(a.created), tns(n.created)],
            ['active', String(a.active), String(l.active ?? false)],
          ]
          for (const [name, p, q] of f)
            if (p !== q) diffs.push(`h${h} sponsor ${c.id} -> ${k} ${name}: indexer ${p} node ${q}`)
        }
      })
    }
    out(`SP parity: ${probe.length} heights, ${rowsSeen} rows compared, ${diffs.length} differences`)
    if (diffs.length) out(diffs.slice(0, 30).join('\n'))
    expect(diffs).toEqual([])
  })

  test('DE-QRY-3 allowance_present and allowance against /cosmos/feegrant, per granter, at every probe height', async () => {
    const diffs: string[] = []
    let rowsSeen = 0
    let ownGrants = 0
    let absent = 0
    let periodic = 0
    for (const h of probe) {
      const rows = (await apiAll('/v5/delegation/fee-grants', 'fee_grants', h)).filter((r) => !r.deleted)
      const byGrantor = new Map<string, any[]>()
      for (const r of rows)
        byGrantor.set(r.grantor_corporation_id, [...(byGrantor.get(r.grantor_corporation_id) ?? []), r])
      await pmap(corps(h), 8, async (c) => {
        const x = await node(`/cosmos/feegrant/v1beta1/issued/${c.policy}?pagination.limit=1000`, h)
        if (x.status !== 200) return void diffs.push(`h${h} granter ${c.id}: node ${x.status}`)
        const theirs = new Map<string, any>((x.json.allowances ?? []).map((g: any) => [g.grantee, g]))
        const ours = new Map<string, any>((byGrantor.get(c.id) ?? []).map((r) => [r.grantee, r]))
        for (const [grantee, row] of ours) {
          rowsSeen++
          if (!row.allowance_present) absent++
          if (
            row.allowance?.allowance?.['@type']?.includes('Periodic') ||
            row.allowance?.allowance?.allowance?.['@type']?.includes('Periodic')
          )
            periodic++
          const g = theirs.get(grantee)
          if (row.allowance_present !== (g !== undefined))
            diffs.push(
              `h${h} ${row.kind} ${c.id} -> ${grantee}: allowance_present ${row.allowance_present} node ${g !== undefined}`
            )
          else if (g && JSON.stringify(row.allowance) !== JSON.stringify(g))
            diffs.push(`h${h} ${row.kind} ${c.id} -> ${grantee}: allowance differs`)
          else if (!g && row.allowance !== null)
            diffs.push(`h${h} ${row.kind} ${c.id} -> ${grantee}: allowance not null`)
        }
        for (const grantee of theirs.keys()) if (!ours.has(grantee)) ownGrants++
      })
    }
    out(
      `FG parity: ${probe.length} heights, ${rowsSeen} rows compared (${absent} with no allowance, ${periodic} periodic), node allowances without a row ${ownGrants}, ${diffs.length} differences`
    )
    if (diffs.length) out(diffs.slice(0, 30).join('\n'))
    expect(diffs).toEqual([])
  })

  test('CO-QRY-1 and CO-QRY-2 sponsor_corporation_id, sponsorship_active and delegate_count against the node', async () => {
    const diffs: string[] = []
    let n = 0
    for (const h of probe) {
      const rows = await apiAll('/v5/corporation/list', 'corporations', h)
      await pmap(rows, 8, async (c) => {
        const x = await node(`/co/v1/get?corporation_id=${c.id}`, h)
        if (x.status !== 200) return void diffs.push(`h${h} corp ${c.id}: node ${x.status}`)
        n++
        const sponsor = zero(x.json.corporation.sponsor_corporation_id)
        if (zero(c.sponsor_corporation_id) !== sponsor)
          diffs.push(`h${h} corp ${c.id} sponsor: ${c.sponsor_corporation_id} node ${sponsor}`)
        let active = false
        if (sponsor !== 'null') {
          const s = await node(`/de/v1/sponsorship/list?sponsor_corporation_id=${sponsor}&response_max_size=1024`, h)
          active = (s.json?.sponsorships ?? []).some(
            (e: any) => e.sponsorship.sponsored_corporation_id === c.id && e.active
          )
        }
        if (c.sponsorship_active !== active)
          diffs.push(`h${h} corp ${c.id} sponsorship_active: ${c.sponsorship_active} node ${active}`)
        const d = await node(`/de/v1/authz/list?corporation_id=${c.id}&response_max_size=1024`, h)
        const count = (d.json?.delegate_authorizations ?? []).length
        if (c.delegate_count !== count)
          diffs.push(`h${h} corp ${c.id} delegate_count: ${c.delegate_count} node ${count}`)
      })
    }
    out(`corporation fields: ${probe.length} heights, ${n} corporations compared, ${diffs.length} differences`)
    if (diffs.length) out(diffs.slice(0, 30).join('\n'))
    expect(diffs).toEqual([])
  })

  test('GET delegate-authorization and sponsorship equal the listed rows at the change heights', async () => {
    const diffs: string[] = []
    let n = 0
    for (const h of probe.filter((_, i) => i % 3 === 0)) {
      const das = (await apiAll('/v5/delegation/delegate-authorizations', 'delegate_authorizations', h)).filter(
        (r) => !r.deleted
      )
      for (const r of das.slice(0, 40)) {
        const g = await api(
          `/v5/delegation/delegate-authorization?corporation_id=${r.corporation_id}&delegate=${r.delegate}`,
          h
        )
        n++
        const { block_height: _b, ...body } = g.json ?? {}
        if (g.status !== 200 || JSON.stringify(body.delegate_authorization) !== JSON.stringify(r))
          diffs.push(`h${h} DA ${r.corporation_id}/${r.delegate}`)
      }
      const sps = (await apiAll('/v5/delegation/sponsorships', 'sponsorships', h)).filter((r) => !r.deleted)
      for (const r of sps.slice(0, 40)) {
        const g = await api(
          `/v5/delegation/sponsorship?sponsor_corporation_id=${r.sponsor_corporation_id}&sponsored_corporation_id=${r.sponsored_corporation_id}`,
          h
        )
        n++
        if (g.status !== 200 || JSON.stringify(g.json.sponsorship) !== JSON.stringify(r))
          diffs.push(`h${h} SP ${r.sponsor_corporation_id}->${r.sponsored_corporation_id}`)
      }
    }
    out(`get equals list: ${n} rows, ${diffs.length} differences`)
    expect(diffs).toEqual([])
  })
})

liveRpc('DE-QRY-7 fee payments against the transactions of the node', () => {
  test('every transaction that names a granter has the row the node data gives, and no other has one', async () => {
    const w = new World(chains)
    const from = Math.max(chains[chains.length - 1].initialHeight, Number(process.env.IDX5_LIVE_PARITY_FROM ?? 0))
    const tip = w.lastHeight
    const txs: any[] = []
    for (let page = 1; ; page++) {
      const r = await call(
        RPC,
        `/tx_search?query=${encodeURIComponent('"tx.height>=1"')}&per_page=100&page=${page}&order_by=${encodeURIComponent('"asc"')}`,
        {}
      )
      expect(r.status).toBe(200)
      const got = r.json.result.txs
      txs.push(...got)
      if (txs.length >= Number(r.json.result.total_count)) break
    }
    const cs = await apiAll('/v5/corporation/list', 'corporations', tip)
    const corpOf = new Map<string, string>(cs.map((c: any) => [c.policy_address, c.id]))
    const rows = await apiAll('/v5/delegation/fee-payments', 'fee_payments', tip)
    const byHash = new Map<string, any>(rows.map((r: any) => [r.tx_hash, r]))
    const seen = new Set<string>()
    const diffs: string[] = []
    let granters = 0
    let sponsored = 0
    let failed = 0
    await pmap(
      txs.filter((t) => Number(t.height) >= from && Number(t.height) <= tip),
      8,
      async (t) => {
        const x = await call(NODE, `/cosmos/tx/v1beta1/txs/${t.hash}`, {})
        const fee = x.json?.tx?.auth_info?.fee
        const granter = fee?.granter ?? ''
        const row = byHash.get(t.hash)
        if (!granter) {
          if (row) diffs.push(`${t.hash}: row without a granter`)
          return
        }
        granters++
        seen.add(t.hash)
        if (!row) return void diffs.push(`${t.hash} h${t.height}: no row for granter ${granter}`)
        const ev = (type: string, key: string): string[] =>
          t.tx_result.events
            .filter((e: any) => e.type === type)
            .flatMap((e: any) => e.attributes.filter((a: any) => a.key === key).map((a: any) => a.value))
        const feeEvent = t.tx_result.events.find(
          (e: any) => e.type === 'tx' && e.attributes.some((a: any) => a.key === 'fee')
        )
        const attr = (k: string) => feeEvent?.attributes.find((a: any) => a.key === k)?.value ?? ''
        const paid = attr('fee')
        const amounts =
          paid === ''
            ? []
            : paid
                .split(',')
                .map((c: string) => /^(\d+)(.+)$/.exec(c))
                .map((m: any) => ({ denom: m[2], amount: m[1] }))
        const h = Number(t.height)
        const co = await node(`/co/v1/get?corporation_id=${corpOf.get(granter) ?? 0}`, h - 1)
        let sponsor = 'null'
        if (corpOf.has(granter) && co.status === 200 && zero(co.json.corporation.sponsor_corporation_id) !== 'null') {
          const sid = zero(co.json.corporation.sponsor_corporation_id)
          const sl = await node(`/de/v1/sponsorship/list?sponsor_corporation_id=${sid}&response_max_size=1024`, h - 1)
          const e = (sl.json?.sponsorships ?? []).find(
            (q: any) => q.sponsorship.sponsored_corporation_id === corpOf.get(granter)
          )
          if (e?.active && e.sponsorship.covers_fees) sponsor = sid
        }
        const sponsorPolicy = [...corpOf].find(([, id]) => id === sponsor)?.[0]
        const expected: Record<string, any> = {
          height: String(h),
          fee: coins(amounts),
          fee_payer: attr('fee_payer'),
          payer_corporation_id: zero(corpOf.get(attr('fee_payer'))),
          fee_granter: granter,
          granter_corporation_id: zero(corpOf.get(granter)),
          sponsor_corporation_id: sponsor,
          sponsor_paid: sponsor !== 'null' && attr('fee_payer') === sponsorPolicy,
          grantee: fee.payer || ev('use_feegrant', 'grantee')[0],
          failed: t.tx_result.code !== 0,
        }
        const got: Record<string, any> = {
          height: row.height,
          fee: coins(row.fee),
          fee_payer: row.fee_payer,
          payer_corporation_id: zero(row.payer_corporation_id),
          fee_granter: row.fee_granter,
          granter_corporation_id: zero(row.granter_corporation_id),
          sponsor_corporation_id: zero(row.sponsor_corporation_id),
          sponsor_paid: row.sponsor_paid,
          grantee: row.grantee,
          failed: row.failed,
        }
        if (expected.sponsor_corporation_id !== 'null') sponsored++
        if (expected.failed) failed++
        for (const k of Object.keys(expected))
          if (String(expected[k]) !== String(got[k]))
            diffs.push(`${t.hash} h${h} ${k}: indexer ${got[k]} node ${expected[k]}`)
      }
    )
    for (const r of rows)
      if (Number(r.height) >= from && !seen.has(r.tx_hash))
        diffs.push(`${r.tx_hash} h${r.height}: row for a tx with no granter in the node`)
    out(
      `FP parity: ${txs.length} transactions, ${granters} name a granter (${sponsored} with a sponsor, ${failed} failed), ${rows.length} rows, ${diffs.length} differences`
    )
    if (diffs.length) out(diffs.slice(0, 30).join('\n'))
    expect(diffs).toEqual([])
  })
})
