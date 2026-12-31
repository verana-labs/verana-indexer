import { existsSync, readdirSync, readFileSync } from 'node:fs'
import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import { getConfigForEnv } from '../../src/knexfile'
import { scaledOf } from '../../src/modules/td/decimal'
import { syncRecording } from '../helper/api_harness'
import { M0_DIR, M5A1_DIR, M5A2_DIR, M5A2_SYNTHETIC_DIR as SYNTHETIC_DIR } from '../helper/recordings'
import { readBlocks } from './recording'

const ALL: [string, string][] = [
  ['m0', M0_DIR],
  ['m5a1', M5A1_DIR],
  ['m5a2', M5A2_DIR],
]
const SETS = ALL.filter(
  ([, dir]) => existsSync(path.join(dir, 'seg1.jsonl.gz')) && existsSync(path.join(dir, 'seg2.jsonl.gz'))
)

const nameOf = (tag: string): string =>
  `${(getConfigForEnv('test').connection as { database: string }).database}_m1b_m5a2u1_${tag}`

const databaseOf = (name: string): Knex => {
  const base = getConfigForEnv('test')
  return knexFactory({
    ...base,
    connection: { ...(base.connection as object), database: name },
    pool: { min: 0, max: 2 },
  })
}

interface RawEvent {
  height: number
  txIndex: number | null
  type: string
  attrs: Record<string, string>
}

const attrsOf = (list: { key: string; value: string }[]): Record<string, string> =>
  Object.fromEntries(list.map((a) => [a.key, a.value]))

// The events of successful transactions and of the end block, in the order the node wrote them
async function rawEvents(files: string[]): Promise<RawEvent[]> {
  const out: RawEvent[] = []
  for (const file of files) {
    for await (const b of readBlocks(file)) {
      ;(b.block_results.txs_results ?? []).forEach((result, txIndex) => {
        if (result.code !== 0) return
        for (const ev of result.events)
          out.push({ height: b.height, txIndex, type: ev.type, attrs: attrsOf(ev.attributes) })
      })
      for (const ev of b.block_results.finalize_block_events ?? [])
        out.push({ height: b.height, txIndex: null, type: ev.type, attrs: attrsOf(ev.attributes) })
    }
  }
  return out
}

const isEv = (e: RawEvent, module: string, type: string): boolean => e.attrs.module === module && e.type === type
const MINT = (e: RawEvent) => isEv(e, 'td', 'mint_trust_units')
const ECO_SLASH = (e: RawEvent) => isEv(e, 'ac', 'slash_participation_trust_deposit')
const PART_EXCL = (e: RawEvent) => isEv(e, 'ac', 'set_participation_exclusion')
const NET_SLASH = (e: RawEvent) => isEv(e, 'td', 'slash_trust_deposit')
const CORP_EXCL = (e: RawEvent) => isEv(e, 'td', 'set_corporation_exclusion')
const REPAY = (e: RawEvent) => isEv(e, 'td', 'repay_slash')
const LEDGER = (e: RawEvent) => MINT(e) || ECO_SLASH(e) || PART_EXCL(e) || NET_SLASH(e) || CORP_EXCL(e) || REPAY(e)

const partKey = (a: Record<string, string>): string => `${a.vs_id}/${a.schema_id}/${a.role}`

interface Td {
  tu: bigint
  fiat: bigint
  debtTu: bigint
  debtFiat: bigint
  count: number
  excluded: boolean
}
const zeroTd = (): Td => ({ tu: 0n, fiat: 0n, debtTu: 0n, debtFiat: 0n, count: 0, excluded: false })

// The ledger of the corporation deposits and the bars, from the events alone
function model(events: RawEvent[], exported: Record<string, Td>, bars: Map<string, string[]>) {
  const tds = new Map<string, Td>(Object.entries(exported).map(([k, v]) => [k, { ...v }]))
  const get = (id: string): Td => {
    const found = tds.get(id)
    if (found) return found
    const fresh = zeroTd()
    tds.set(id, fresh)
    return fresh
  }
  const bar = (a: Record<string, string>) => {
    if (a.bar_change === undefined) return
    const key = `${a.ecosystem_id}/${a.corporation_id}`
    const list = bars.get(key) ?? []
    if (a.bar_change === 'added') bars.set(key, [...list, partKey(a)])
    else {
      const next = list.filter((p) => p !== partKey(a))
      if (next.length === 0) bars.delete(key)
      else bars.set(key, next)
    }
  }
  for (const e of events) {
    const a = e.attrs
    if (MINT(e)) {
      const d = get(a.corporation_id)
      d.tu += scaledOf(a.minted_tu)
      d.fiat += scaledOf(a.minted_fiat)
    } else if (ECO_SLASH(e)) {
      const d = get(a.corporation_id)
      d.tu -= scaledOf(a.tu_amount)
      d.fiat -= scaledOf(a.slashed_fiat)
      bar(a)
    } else if (PART_EXCL(e)) {
      bar(a)
    } else if (NET_SLASH(e)) {
      const d = get(a.corporation_id)
      d.tu -= scaledOf(a.tu_amount)
      d.fiat -= scaledOf(a.fiat_amount)
      d.debtTu += scaledOf(a.tu_amount)
      d.debtFiat += scaledOf(a.fiat_amount)
      d.count++
      if (a.exclude === 'true') d.excluded = true
    } else if (CORP_EXCL(e)) {
      get(a.corporation_id).excluded = a.excluded === 'true'
    } else if (REPAY(e)) {
      const d = get(a.corporation_id)
      d.tu += scaledOf(a.debt_tu)
      d.fiat += scaledOf(a.debt_fiat)
      if (a.vs_id === undefined) {
        d.debtTu = 0n
        d.debtFiat = 0n
      } else bar(a)
    }
  }
  return { tds, bars }
}

describe('there is a recording to replay', () => {
  test('the committed recordings are present', () => {
    expect(SETS.length).toBeGreaterThanOrEqual(2)
  })
})

describe.each(SETS)('the trust deposit ledger over %s', (tag, dir) => {
  let db: Knex
  let events: RawEvent[]
  let exported: {
    corporation_id: string
    tu: string
    fiat_cost: string
    unrepaid_slash: string
    unrepaid_fiat: string
    slash_count: number
    excluded: boolean
  }[]
  let exportedBars: { ecosystem_id: string; corporation_id: string; participations: Record<string, string>[] }[]
  let seg1Events: RawEvent[]
  let exportHeight: number
  const name = nameOf(tag)

  beforeAll(async () => {
    const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))
    const file = readdirSync(dir).find((f) => /^export-\d+\.json$/.test(f)) as string
    const state = JSON.parse(readFileSync(path.join(dir, file), 'utf8'))
    const app = state.app_state ?? state
    exported = app.td.trust_deposits
    exportedBars = app.td.ecosystem_bars
    exportHeight = Number(/export-(\d+)/.exec(file)?.[1])
    events = await rawEvents(files)
    seg1Events = events.filter((e) => e.height <= exportHeight)
    await syncRecording(name, files[0])
    await syncRecording(name, files[1])
    db = databaseOf(name)
  }, 900000)
  afterAll(async () => {
    await db?.destroy()
  })

  const ledger = (events: RawEvent[]) => events.filter(LEDGER)

  const liveRows = async (table: string, height?: number) => {
    const query = db(table).orderBy(['entry_id', 'valid_from'])
    if (height === undefined) query.whereNull('valid_to')
    else query.where('valid_from', '<=', height).where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', height))
    return (await query) as Record<string, unknown>[]
  }

  test('there are ledger events to replay', () => {
    expect(ledger(events).length).toBeGreaterThan(0)
  })

  test('T18 E8 the deposits and bars at the export height are the exported ones, and the restart finds them equal', async () => {
    const rows = await liveRows('trust_deposit_v', exportHeight)
    expect(rows.map((r) => String(r.entry_id)).sort()).toEqual(exported.map((d) => d.corporation_id).sort())
    const byId = new Map(rows.map((r) => [String(r.entry_id), r]))
    for (const d of exported) {
      const r = byId.get(d.corporation_id) as Record<string, unknown>
      expect([
        d.corporation_id,
        scaledOf(r.tu),
        scaledOf(r.fiat_cost),
        scaledOf(r.unrepaid_slash),
        scaledOf(r.unrepaid_fiat),
        Number(r.slash_count),
        r.excluded,
      ]).toEqual([
        d.corporation_id,
        scaledOf(d.tu),
        scaledOf(d.fiat_cost),
        scaledOf(d.unrepaid_slash),
        scaledOf(d.unrepaid_fiat),
        d.slash_count,
        d.excluded,
      ])
    }
    const bars = (await liveRows('ecosystem_bar_v', exportHeight)).filter((r) => r.deleted === false)
    expect(
      bars
        .map((r) => [`${r.ecosystem_id}/${r.corporation_id}`, r.participations])
        .sort((a, b) => String(a[0]).localeCompare(String(b[0])))
    ).toEqual(
      exportedBars
        .map((b) => [`${b.ecosystem_id}/${b.corporation_id}`, b.participations])
        .sort((a, b) => String(a[0]).localeCompare(String(b[0])))
    )
    const genesis = await db('activity_items')
      .whereIn('entity_type', ['TRUST_DEPOSIT', 'ECOSYSTEM_BAR'])
      .where('origin', 'GENESIS')
    expect(genesis).toEqual([])
  })

  test('T7 E4 the ledger of the events alone gives the corporation deposits and the live bars at the tip', async () => {
    const start: Record<string, Td> = {}
    for (const d of exported) {
      start[d.corporation_id] = {
        tu: scaledOf(d.tu),
        fiat: scaledOf(d.fiat_cost),
        debtTu: scaledOf(d.unrepaid_slash),
        debtFiat: scaledOf(d.unrepaid_fiat),
        count: d.slash_count,
        excluded: d.excluded,
      }
    }
    const bars = new Map(
      exportedBars.map((b) => [`${b.ecosystem_id}/${b.corporation_id}`, b.participations.map(partKey)])
    )
    // the first segment from nothing, the second from the export
    const first = model(seg1Events, {}, new Map())
    const second = model(
      events.filter((e) => e.height > exportHeight),
      Object.fromEntries(first.tds.entries()),
      new Map(first.bars)
    )
    for (const [id, d] of Object.entries(start)) expect([id, first.tds.get(id)]).toEqual([id, d])
    expect([...bars.keys()].sort()).toEqual([...first.bars.keys()].sort())
    const rows = await liveRows('trust_deposit_v')
    expect(rows.map((r) => String(r.entry_id)).sort()).toEqual([...second.tds.keys()].sort())
    for (const r of rows) {
      const m = second.tds.get(String(r.entry_id)) as Td
      expect([
        r.entry_id,
        scaledOf(r.tu),
        scaledOf(r.fiat_cost),
        scaledOf(r.unrepaid_slash),
        scaledOf(r.unrepaid_fiat),
        Number(r.slash_count),
        r.excluded,
      ]).toEqual([r.entry_id, m.tu, m.fiat, m.debtTu, m.debtFiat, m.count, m.excluded])
    }
    const live = (await liveRows('ecosystem_bar_v')).filter((r) => r.deleted === false)
    expect(live.map((r) => `${r.ecosystem_id}/${r.corporation_id}`).sort()).toEqual([...second.bars.keys()].sort())
    for (const r of live) {
      const list = (r.participations as Record<string, string>[]).map(partKey)
      expect([`${r.ecosystem_id}/${r.corporation_id}`, list]).toEqual([
        `${r.ecosystem_id}/${r.corporation_id}`,
        second.bars.get(`${r.ecosystem_id}/${r.corporation_id}`),
      ])
    }
  })

  test('every ledger event gives its items: the deposit, the corporation and the bar, in that order', async () => {
    const expected: string[] = []
    for (const e of ledger(events)) {
      const a = e.attrs
      const at = `${e.height} ${e.type}`
      const part = a.vs_id === undefined ? null : partKey(a)
      const bar = a.bar_change === undefined ? [] : [`${at} ECOSYSTEM_BAR ${a.ecosystem_id}/${a.corporation_id}`]
      if (MINT(e) || ECO_SLASH(e) || (REPAY(e) && part)) {
        expected.push(`${at} PARTICIPATION_TRUST_DEPOSIT ${part}`)
        expected.push(`${at} TRUST_DEPOSIT ${a.corporation_id}`, ...bar)
      } else if (PART_EXCL(e)) {
        expected.push(`${at} PARTICIPATION_TRUST_DEPOSIT ${part}`, ...bar)
      } else {
        expected.push(`${at} TRUST_DEPOSIT ${a.corporation_id}`)
      }
    }
    const types = new Set(ledger(events).map((e) => e.type))
    const got = (
      (await db('activity_items')
        .whereIn('entity_type', ['TRUST_DEPOSIT', 'PARTICIPATION_TRUST_DEPOSIT', 'ECOSYSTEM_BAR'])
        .whereNot('origin', 'GENESIS')
        .orderBy('id')) as Record<string, unknown>[]
    )
      .filter(
        (i) =>
          types.has(String(i.event_type)) &&
          [
            'mint_trust_units',
            'slash_participation_trust_deposit',
            'set_participation_exclusion',
            'slash_trust_deposit',
            'set_corporation_exclusion',
            'repay_slash',
          ].includes(String(i.event_type))
      )
      .map((i) => `${i.height} ${i.event_type} ${i.entity_type} ${i.entity_key}`)
    expect(got).toEqual(expected)
    expect(expected.length).toBeGreaterThan(0)
  })

  test('T6 A13 one mint row per mint event with its values, and the validated entry of the closing event of its message', async () => {
    const wanted = events.filter(MINT)
    const rows = (await db('td_mint').orderBy('id')) as Record<string, unknown>[]
    expect(rows).toHaveLength(wanted.length)
    wanted.forEach((e, at) => {
      const a = e.attrs
      const row = rows[at]
      const closedBy = events
        .slice(events.indexOf(e) + 1)
        .find(
          (x) =>
            x.txIndex === e.txIndex &&
            x.attrs.msg_index === a.msg_index &&
            (isEv(x, 'ac', 'validate_onboarding') ||
              isEv(x, 'ac', 'credential_issuance') ||
              isEv(x, 'ac', 'credential_presentation'))
        )
      expect([
        row.id,
        row.height,
        Number(row.corporation_id),
        row.vs_id,
        row.schema_id,
        row.role,
        row.amount,
        scaledOf(row.minted_tu),
        scaledOf(row.minted_fiat),
        scaledOf(row.tu_peg_value),
        row.accreditation_id,
        row.exchange_id,
      ]).toEqual([
        String(at + 1),
        String(e.height),
        Number(a.corporation_id),
        a.vs_id,
        a.schema_id,
        a.role,
        a.amount,
        scaledOf(a.minted_tu),
        scaledOf(a.minted_fiat),
        scaledOf(a.tu_peg_value),
        closedBy && isEv(closedBy, 'ac', 'validate_onboarding') ? closedBy.attrs.accreditation_id : null,
        closedBy && !isEv(closedBy, 'ac', 'validate_onboarding') ? closedBy.attrs.exchange_id : null,
      ])
      expect(String(row.msg)).toMatch(/^Msg(ValidateOnboarding|RecordCredentialIssuance|RecordCredentialPresentation)$/)
    })
  })

  test('S13 one sanction row per slash, exclusion and repay event with its kind and values', async () => {
    const wanted = events.filter((e) => ECO_SLASH(e) || PART_EXCL(e) || NET_SLASH(e) || CORP_EXCL(e) || REPAY(e))
    const rows = (await db('td_sanction').orderBy('id')) as Record<string, unknown>[]
    expect(rows).toHaveLength(wanted.length)
    wanted.forEach((e, at) => {
      const a = e.attrs
      const row = rows[at]
      const kind = ECO_SLASH(e)
        ? 'ECOSYSTEM_SLASH'
        : PART_EXCL(e)
          ? 'PARTICIPATION_EXCLUSION'
          : NET_SLASH(e)
            ? 'NETWORK_SLASH'
            : CORP_EXCL(e)
              ? 'CORPORATION_EXCLUSION'
              : 'REPAYMENT'
      expect([row.kind, String(row.height), row.bar_change]).toEqual([kind, String(e.height), a.bar_change ?? null])
      expect(row.vs_id === null ? null : `${row.vs_id}/${row.schema_id}/${row.role}`).toEqual(
        a.vs_id === undefined ? null : partKey(a)
      )
      if (a.corporation_id !== undefined) expect(row.corporation_id).toBe(a.corporation_id)
      if (kind === 'ECOSYSTEM_SLASH')
        expect([scaledOf(row.tu_amount), scaledOf(row.slashed_fiat), row.exclude]).toEqual([
          scaledOf(a.tu_amount),
          scaledOf(a.slashed_fiat),
          a.exclude === 'true',
        ])
      if (kind === 'NETWORK_SLASH') {
        expect([scaledOf(row.tu_amount), scaledOf(row.slashed_fiat), row.exclude]).toEqual([
          scaledOf(a.tu_amount),
          scaledOf(a.fiat_amount),
          a.exclude === 'true',
        ])
        expect(scaledOf(row.percent)).toBe(scaledOf((JSON.parse(a.msg) as { percent: string }).percent))
      }
      if (kind === 'REPAYMENT') {
        expect([scaledOf(row.debt_tu), scaledOf(row.debt_fiat), row.repay_amount, row.funding_account]).toEqual([
          scaledOf(a.debt_tu),
          scaledOf(a.debt_fiat),
          a.repay_amount ?? '0',
          a.funding_account ?? null,
        ])
      }
      if (kind === 'PARTICIPATION_EXCLUSION' || kind === 'CORPORATION_EXCLUSION')
        expect(row.excluded).toBe(a.excluded === 'true')
      if (row.vs_id !== null) expect(row.ecosystem_id).not.toBeNull()
      else expect(row.ecosystem_id).toBeNull()
    })
  })

  test('T8 S9 the sums of the participation deposits and the latest slash and repayment follow the sanction rows', async () => {
    const sums = new Map<string, { slash: bigint; repaid: bigint }>()
    for (const e of events) {
      if (!ECO_SLASH(e) && !(REPAY(e) && e.attrs.vs_id !== undefined)) continue
      const key = partKey(e.attrs)
      const s = sums.get(key) ?? { slash: 0n, repaid: 0n }
      if (ECO_SLASH(e)) s.slash += scaledOf(e.attrs.tu_amount)
      else s.repaid += scaledOf(e.attrs.debt_tu)
      sums.set(key, s)
    }
    const rows = (await db('td_sanction').whereNotNull('ptd_entry_id')) as Record<string, unknown>[]
    const got = new Map<string, { slash: bigint; repaid: bigint }>()
    for (const r of rows) {
      if (r.kind !== 'ECOSYSTEM_SLASH' && r.kind !== 'REPAYMENT') continue
      const key = `${r.vs_id}/${r.schema_id}/${r.role}`
      const s = got.get(key) ?? { slash: 0n, repaid: 0n }
      if (r.kind === 'ECOSYSTEM_SLASH') s.slash += scaledOf(r.tu_amount)
      if (r.kind === 'REPAYMENT') s.repaid += scaledOf(r.debt_tu)
      got.set(key, s)
    }
    expect(got).toEqual(sums)
    const entries = await db('participation_trust_deposit_keys').select('key', 'entry_id')
    for (const row of rows) expect(entries.some((k) => String(k.entry_id) === String(row.ptd_entry_id))).toBe(true)
  })

  test('S3 the revoke cascade follows the slash item of the participation in the same block', async () => {
    const slashes = events.filter((e) => ECO_SLASH(e))
    let cascades = 0
    for (const e of slashes) {
      const revoked = events.filter(
        (x, i) =>
          i > events.indexOf(e) &&
          x.txIndex === e.txIndex &&
          x.height === e.height &&
          x.attrs.msg_index === e.attrs.msg_index &&
          isEv(x, 'ac', 'revoke_accreditation') &&
          partKey(x.attrs) === partKey(e.attrs)
      )
      if (revoked.length === 0) continue
      cascades++
      const list = (await db('activity_items')
        .where({ entity_type: 'PARTICIPATION_TRUST_DEPOSIT', height: String(e.height), entity_key: partKey(e.attrs) })
        .orderBy('id')) as Record<string, unknown>[]
      const at = list.findIndex((i) => i.event_type === 'slash_participation_trust_deposit')
      expect(at).toBeGreaterThanOrEqual(0)
      expect(list.slice(at + 1).filter((i) => i.event_type === 'revoke_accreditation').length).toBeGreaterThanOrEqual(1)
      expect(list.slice(0, at).some((i) => i.event_type === 'revoke_accreditation')).toBe(false)
    }
    if (tag !== 'm5a1') expect(cascades).toBeGreaterThan(0)
  })
})

const run = (ok: boolean) => (ok ? test : test.skip)
const continuation = (file: string): boolean =>
  existsSync(path.join(M5A2_DIR, 'seg1.jsonl.gz')) && existsSync(path.join(SYNTHETIC_DIR, file))

describe('the M5a2 synthetic continuations', () => {
  const synced = async (tag: string) => {
    const name = nameOf(`cont_${tag}`)
    await syncRecording(name, path.join(M5A2_DIR, 'seg1.jsonl.gz'))
    return name
  }

  run(continuation('blocks-mint-zero.jsonl.gz'))(
    'a validation that mints zero units adds its cost basis to both deposits of each beneficiary, keeps the deposits and writes two mint rows',
    async () => {
      const name = await synced('mint_zero')
      const db = databaseOf(name)
      try {
        const before = Number(((await db('td_mint').count('* as n').first()) as { n: string }).n)
        const live = async (table: string, where: Record<string, unknown>) =>
          (await db(table).where(where).whereNull('valid_to').first()) as Record<string, unknown>
        const tds = [await live('trust_deposit_v', { entry_id: 24 }), await live('trust_deposit_v', { entry_id: 27 })]
        await syncRecording(name, path.join(SYNTHETIC_DIR, 'blocks-mint-zero.jsonl.gz'))
        const rows = (await db('td_mint').orderBy('id')) as Record<string, unknown>[]
        expect(rows).toHaveLength(before + 2)
        const added = rows.slice(-2)
        expect(
          added.map((r) => [scaledOf(r.minted_tu), scaledOf(r.minted_fiat), r.accreditation_id, r.height])
        ).toEqual([
          [0n, 1n, '38', '1432'],
          [0n, 1n, '38', '1432'],
        ])
        const after = [await live('trust_deposit_v', { entry_id: 24 }), await live('trust_deposit_v', { entry_id: 27 })]
        after.forEach((row, i) => {
          expect(scaledOf(row.tu)).toBe(scaledOf(tds[i].tu))
          expect(scaledOf(row.fiat_cost)).toBe(scaledOf(tds[i].fiat_cost) + 1n)
        })
        for (const r of added) {
          const ptd = await db('participation_trust_deposit_v')
            .where({ vs_id: r.vs_id, schema_id: r.schema_id, role: r.role, deleted: false })
            .whereNull('valid_to')
            .first()
          expect(ptd).toBeDefined()
        }
      } finally {
        await db.destroy()
      }
    },
    900000
  )

  run(continuation('blocks-close-errors.jsonl.gz'))(
    'the blocks with close errors hold no ledger event: no mint, no sanction and no deposit item is added',
    async () => {
      const name = await synced('close_errors')
      const db = databaseOf(name)
      try {
        const count = async () => ({
          mints: Number(((await db('td_mint').count('* as n').first()) as { n: string }).n),
          sanctions: Number(((await db('td_sanction').count('* as n').first()) as { n: string }).n),
          items: Number(
            (
              (await db('activity_items')
                .whereIn('entity_type', ['TRUST_DEPOSIT', 'ECOSYSTEM_BAR'])
                .count('* as n')
                .first()) as { n: string }
            ).n
          ),
        })
        const before = await count()
        await syncRecording(name, path.join(SYNTHETIC_DIR, 'blocks-close-errors.jsonl.gz'))
        expect(await count()).toEqual(before)
      } finally {
        await db.destroy()
      }
    },
    900000
  )
})
