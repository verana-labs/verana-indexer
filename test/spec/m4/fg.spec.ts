// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-DE-QRY-3 List Fee Grants (spec L3586-3661)
import { makeAccount } from '../m1b/_expect'
import { expectLike, fgJson } from './_expected'
import {
  alive,
  canon,
  close,
  eachOf,
  emptyIn,
  enc,
  expectOk,
  expectProblem,
  type Fx,
  getAt,
  itFake,
  open,
  probeHeights,
  shape,
  vsEntries,
  vsIdsOf,
} from './_fixture'
import { startApi } from './_harness'
import { paginationSuite } from './_listsuite'
import type { FgRow } from './_model'
import { DATASETS, MSG_TYPES, messageOfType, parseNs, renderNs } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(300_000)

const L = '/v5/delegation/fee-grants'
const mkey = (r: FgRow) => `${r.grantor}/${r.grantee}`
const akey = (r: any) => `${r.grantor_corporation_id}/${r.grantee}`
const sorted = (a: string[] | null | undefined) => (a ? [...a].sort() : a)

describe.each(DATASETS)('DE-QRY-3 $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'fg')
    await alive(fx, L)
  }, 600_000)
  afterAll(() => close(fx))

  // oldest first: the default sort is -id, and the model lists rows in id order
  const listAt = async (q: string, h?: number): Promise<any[]> =>
    expectOk(await getAt(fx, `${L}?${[q, 'limit=1024', 'sort=id'].filter(Boolean).join('&')}`, h)).fee_grants
  const genesisKeys = (h: number) =>
    new Set(
      w
        .fgAt(h)
        .filter((r) => r.genesis)
        .map((r) => `${mkey(r)}@${r.granted_height}`)
    )
  const liveRows = (h: number) => w.fgAt(h).filter((r) => w.liveAt(r.del, h))
  const allRows = (h: number) => w.fgAt(h)
  const present = (r: FgRow, h: number) => w.allowancePresent(r, h)
  const expiredOf = (r: FgRow, h: number) => fgJson(w, fx.proxy, r, h, null).expired as boolean

  // The block a grant reads its entries at: the response block, or the last block of an ended grant
  const entriesHeight = (r: FgRow, h: number) => (r.del === null || w.liveAt(r.del, h) ? h : r.del.height - 1)

  // The listed rows against the model rows, in id order, each in full
  async function expectList(api: any[], rows: FgRow[], h: number, proxy = fx.proxy): Promise<void> {
    const gen = genesisKeys(h)
    const a = canon(
      api,
      (r) => Number(r.granted_height),
      (r) => gen.has(`${akey(r)}@${r.granted_height}`),
      akey
    )
    const m = canon(
      rows,
      (r) => r.granted_height,
      (r) => r.genesis,
      mkey
    )
    expect(a.map((r) => `${akey(r)}@${r.granted_height}`)).toEqual(m.map((r) => `${mkey(r)}@${r.granted_height}`))
    const entries = new Map<number, any[]>()
    for (const row of m) {
      const from = entriesHeight(row, h)
      if (row.kind === 'VS_ACCOUNT' && !entries.has(from)) entries.set(from, await vsEntries(fx, from))
    }
    a.forEach((r, i) => {
      const row = m[i]
      const vs =
        row.kind === 'VS_ACCOUNT'
          ? vsIdsOf(entries.get(entriesHeight(row, h)) as any[], row.grantor, row.grantee)
          : null
      const want = fgJson(w, proxy, row, h, vs)
      if (want.allowed_msg_type_urls) want.allowed_msg_type_urls = sorted(want.allowed_msg_type_urls)
      if (want.vs_ids) want.vs_ids = [...want.vs_ids].sort((x: string, y: string) => Number(x) - Number(y))
      expectLike(
        {
          ...r,
          allowed_msg_type_urls: sorted(r.allowed_msg_type_urls),
          vs_ids: Array.isArray(r.vs_ids)
            ? [...r.vs_ids].sort((x: string, y: string) => Number(x) - Number(y))
            : r.vs_ids,
        },
        want,
        `${mkey(row)}@${h}`
      )
    })
  }

  describe('L3586-3661 the list', () => {
    it('answers { fee_grants, block_height } with the response block', async () => {
      const body = expectOk(await getAt(fx, `${L}?limit=1`))
      expect(Object.keys(body).sort()).toEqual(['block_height', 'fee_grants'])
      expect(body.block_height).toBe(String(last))
      expect(expectOk(await getAt(fx, `${L}?limit=1`, w.firstHeight)).block_height).toBe(String(w.firstHeight))
    })

    it.each(probeHeights(w, 9).map((h) => [h]))('every live grant at height %i has the model fields', async (h) => {
      await expectList(await listAt('', h), liveRows(h), h)
    })

    it.each(
      probeHeights(w, 9).map((h) => [h])
    )('include_deleted=true adds the revoked and replaced grants at height %i', async (h) => {
      await expectList(await listAt('include_deleted=true', h), allRows(h), h)
    })

    it('the rows hold exactly the registry fields of the object', async () => {
      for (const r of await listAt('include_deleted=true')) shape('FeeGrant', r)
    })

    it('E1 E5 E7 times, durations and ids use their encodings', async () => {
      const time = /^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:]{8}(\.[0-9]{3}|\.[0-9]{6}|\.[0-9]{9})?Z$/
      for (const r of await listAt('include_deleted=true')) {
        expect(r.id).toMatch(/^[1-9][0-9]*$/)
        expect(r.grantor_corporation_id).toMatch(/^[1-9][0-9]*$/)
        expect(r.granted_height).toMatch(/^[1-9][0-9]*$/)
        expect(r.granted_at).toMatch(time)
        if (r.expiration !== null) expect(r.expiration).toMatch(time)
        if (r.period !== null) expect(r.period).toMatch(/^[0-9]+s$/)
        expect(r.grantee).toBe(r.grantee.toLowerCase())
        expect(r.granter).toBe(r.granter.toLowerCase())
        for (const c of r.spend_limit) expect(c.amount).toMatch(/^[1-9][0-9]*$/)
        for (const id of r.vs_ids) expect(id).toMatch(/^[1-9][0-9]*$/)
        if (r.sponsored_corporation_id !== null) expect(r.sponsored_corporation_id).toMatch(/^[1-9][0-9]*$/)
      }
    })

    it('L3611-3630 kind decides the fields: msg_types and allowed_msg_type_urls of SPONSORSHIP, vs_ids of VS_ACCOUNT, sponsored_corporation_id', async () => {
      for (const r of await listAt('include_deleted=true')) {
        if (r.kind === 'SPONSORSHIP') {
          expect(r.msg_types).toEqual([])
          expect(Array.isArray(r.allowed_msg_type_urls)).toBe(true)
          expect(r.sponsored_corporation_id).toMatch(/^[1-9][0-9]*$/)
          expect(r.vs_ids).toEqual([])
        } else {
          expect(r.allowed_msg_type_urls).toBeNull()
          expect(r.sponsored_corporation_id).toBeNull()
          if (r.kind === 'DELEGATE') expect(r.vs_ids).toEqual([])
        }
      }
    })

    it('a key never holds two live grants', async () => {
      const seen = new Set<string>()
      for (const r of await listAt('')) {
        expect(seen.has(akey(r))).toBe(false)
        seen.add(akey(r))
      }
    })
  })

  describe('L3592-3604 filters', () => {
    const now = liveRows(last)
    const grantors = [...new Set(w.fg.map((r) => r.grantor))].slice(0, 4)
    const grantees = [...new Set(w.fg.map((r) => r.grantee))].slice(0, 4)

    it.each(['DELEGATE', 'VS_ACCOUNT', 'SPONSORSHIP'])('kind=%s keeps the grants of that kind', async (kind) => {
      await expectList(
        await listAt(`kind=${kind}`),
        now.filter((r) => r.kind === kind),
        last
      )
      await expectList(
        await listAt(`kind=${kind}&include_deleted=true`),
        allRows(last).filter((r) => r.kind === kind),
        last
      )
    })

    eachOf(
      grantors.map((g) => [g]),
      emptyIn(ds, ['m3a', 'm3b'], 'the recording holds no fee grant')
    )('grantor_corporation_id=%s keeps the grants of that corporation', async (g) => {
      await expectList(
        await listAt(`grantor_corporation_id=${g}`),
        now.filter((r) => r.grantor === g),
        last
      )
      await expectList(
        await listAt(`grantor_corporation_id=${g}&include_deleted=true`),
        allRows(last).filter((r) => r.grantor === g),
        last
      )
    })

    eachOf(
      grantees.map((g) => [g]),
      emptyIn(ds, ['m3a', 'm3b'], 'the recording holds no fee grant')
    )('grantee=%s keeps the grants of that account, upper case accepted', async (g) => {
      await expectList(
        await listAt(`grantee=${g}`),
        now.filter((r) => r.grantee === g),
        last
      )
      await expectList(
        await listAt(`grantee=${g.toUpperCase()}`),
        now.filter((r) => r.grantee === g),
        last
      )
    })

    it('the pair (grantor_corporation_id, grantee) names at most one live grant', async () => {
      for (const r of now.slice(0, 12)) {
        const rows = await listAt(`grantor_corporation_id=${r.grantor}&grantee=${r.grantee}`)
        expect(rows).toHaveLength(1)
        await expectList(rows, [r], last)
      }
    })

    it('a grantee no grant holds gives an empty list', async () => {
      expect(await listAt(`grantee=${makeAccount(910)}`)).toEqual([])
    })

    it('vs_id keeps the VS_ACCOUNT grants the entry contributes to', async () => {
      const entries = await vsEntries(fx, last)
      for (const v of entries.slice(0, 40)) {
        const want = now.filter((r) => r.kind === 'VS_ACCOUNT' && vsIdsOf(entries, r.grantor, r.grantee).includes(v.id))
        await expectList(await listAt(`vs_id=${v.id}`), want, last)
      }
    })

    it('vs_id with include_deleted=true also keeps the ended grants the entry contributed to at their last block', async () => {
      const entries = await vsEntries(fx, last)
      for (const v of entries.slice(0, 40)) {
        const want: FgRow[] = []
        for (const r of allRows(last).filter((x) => x.kind === 'VS_ACCOUNT')) {
          const from = entriesHeight(r, last)
          if (vsIdsOf(await vsEntries(fx, from), r.grantor, r.grantee).includes(v.id)) want.push(r)
        }
        await expectList(await listAt(`vs_id=${v.id}&include_deleted=true`), want, last)
      }
    })

    it('msg_type keeps grants whose msg_types contains it, and SPONSORSHIP grants allowing every URL of the type (A9)', async () => {
      const present_ = [...new Set(w.fg.flatMap((r) => r.msg_types))]
      const allowed = [...new Set(w.fg.flatMap((r) => r.terms.at(last)?.allowed ?? []))]
      const urls = MSG_TYPES.slice(1).filter((t) => allowed.includes(messageOfType(t).url))
      const absent = MSG_TYPES.slice(1).filter((t) => !present_.includes(t) && !urls.includes(t))
      for (const t of [...present_.slice(0, 3), ...urls.slice(0, 3), ...absent.slice(0, 2)]) {
        const url = messageOfType(t).url
        const want = now.filter((r) =>
          r.kind === 'SPONSORSHIP' ? (r.terms.at(last)?.allowed ?? []).includes(url) : r.msg_types.includes(t)
        )
        await expectList(await listAt(`msg_type=${t}`), want, last)
      }
    })

    it('allowance_present filters on the derived flag', async () => {
      for (const v of [true, false]) {
        await expectList(
          await listAt(`allowance_present=${v}`),
          now.filter((r) => present(r, last) === v),
          last
        )
        await expectList(
          await listAt(`allowance_present=${v}&include_deleted=true`),
          allRows(last).filter((r) => present(r, last) === v),
          last
        )
      }
    })

    it('only_active keeps live grants with expired false and allowance_present true', async () => {
      for (const h of probeHeights(w, 6)) {
        const rows = liveRows(h)
        await expectList(
          await listAt('only_active=true', h),
          rows.filter((r) => !expiredOf(r, h) && present(r, h)),
          h
        )
        await expectList(await listAt('only_active=false', h), rows, h)
      }
    })

    it('filters combine with AND, evaluated at the response block', async () => {
      for (const h of probeHeights(w, 5)) {
        const rows = liveRows(h)
        for (const r of rows.slice(0, 2)) {
          await expectList(
            await listAt(`kind=${r.kind}&grantor_corporation_id=${r.grantor}&only_active=true`, h),
            rows.filter((x) => x.kind === r.kind && x.grantor === r.grantor && !expiredOf(x, h) && present(x, h)),
            h
          )
        }
      }
    })

    it('modified_after keeps the grants with an item strictly after the instant', async () => {
      const times = new Set<bigint>()
      for (const it of w.items.filter((i) => i.entity_type === 'FEE_GRANT' && i.origin !== 'GENESIS').slice(0, 6))
        times.add(w.timeNs(it.height))
      for (const t of [...times].slice(0, 4)) {
        for (const bump of [-1n, 0n]) {
          const keep = now.filter((r) => {
            const m = w.lastItemTime('FEE_GRANT', mkey(r), last)
            return m !== null && m > t + bump
          })
          await expectList(await listAt(`modified_after=${enc(renderNs(t + bump))}`), keep, last)
        }
      }
    })

    it.each([
      'kind=OTHER',
      'kind=delegate',
      'kind=',
      'msg_type=MSG_TYPE_NOT_A_TYPE',
      'msg_type=start_onboarding',
      'grantee=abc',
      'grantee=verana1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq',
      `grantee=${makeAccount(2, 'cosmos')}`,
      'grantor_corporation_id=abc',
      'grantor_corporation_id=-1',
      'vs_id=abc',
      'allowance_present=maybe',
      'only_active=2',
      'include_deleted=yes',
      'modified_after=yesterday',
    ])('400 for %s', async (q) => {
      expectProblem(await getAt(fx, `${L}?${q}`), 400)
    })
  })

  describe('pagination', () => {
    paginationSuite(() => fx, L, 'fee_grants', 'include_deleted=true')
  })

  describe('L3623-3661 expired and allowance_present', () => {
    // the first block whose time is at or after the instant
    const firstAtOrAfter = (ns: bigint): number | null => {
      for (let h = w.firstHeight; h <= last; h++) if (w.timeNs(h) >= ns) return h
      return null
    }
    const rows = w.fg.filter((r) => r.terms.at(last)?.period === null && r.terms.at(last)?.expiration !== null)
    const heights = (xs: number[]) =>
      [...new Set(xs)].filter((h) => h >= w.firstHeight && h <= last).sort((a, b) => a - b)

    it('expired is true from the block at or after expiration when there is no period, and never with a period', async () => {
      for (const r of rows.slice(0, 8)) {
        const exp = parseNs(r.terms.at(last)?.expiration as string)
        const edge = firstAtOrAfter(exp)
        if (edge === null) continue
        for (const h of heights([edge - 1, edge, edge + 1])) {
          if (h < r.granted_height || !w.liveAt(r.del, h)) continue
          const row = (await listAt(`grantor_corporation_id=${r.grantor}&grantee=${r.grantee}`, h))[0]
          expect({ h, expired: row?.expired }).toEqual({ h, expired: w.timeNs(h) >= exp })
        }
      }
      for (const r of w.fg.filter((x) => x.terms.at(last)?.period !== null && w.liveAt(x.del, last))) {
        const row = (await listAt(`grantor_corporation_id=${r.grantor}&grantee=${r.grantee}`))[0]
        expect(row.expired).toBe(false)
      }
    })

    it('L3646 allowance_present is false from the first block at or after expiration when there is no period (rule 2)', async () => {
      for (const r of rows.slice(0, 8)) {
        const exp = parseNs(r.terms.at(last)?.expiration as string)
        const edge = firstAtOrAfter(exp)
        if (edge === null) continue
        for (const h of heights([edge - 1, edge])) {
          if (h < r.granted_height || !w.liveAt(r.del, h)) continue
          const row = (await listAt(`grantor_corporation_id=${r.grantor}&grantee=${r.grantee}`, h))[0]
          expect({ h, present: row?.allowance_present }).toEqual({ h, present: present(r, h) })
          if (h >= edge) {
            expect(row.allowance_present).toBe(false)
            expect(row.available_fee_spend).toBeNull()
          }
        }
      }
    })

    it('L3648 rule 3: a grant with a period is never pruned: it changes only with set_feegrant and revoke_feegrant', async () => {
      for (const h of probeHeights(w, 8)) {
        for (const r of liveRows(h).filter((x) => x.terms.at(h)?.period !== null)) {
          const row = (await listAt(`grantor_corporation_id=${r.grantor}&grantee=${r.grantee}`, h))[0]
          expect(row.allowance_present).toBe(
            w.slots.get(w.slotKey(w.policyOf(r.grantor) as string, r.grantee))?.at(h) === true
          )
        }
      }
    })

    it('rule 5 a deleted grant has allowance_present false and no available_fee_spend', async () => {
      for (const r of await listAt('include_deleted=true')) {
        if (!r.deleted) continue
        expect(r.allowance_present).toBe(false)
        expect(r.available_fee_spend).toBeNull()
      }
    })

    it('rule 1 and A1 allowance_present follows the slot at every probe height, a de row or not', async () => {
      for (const h of probeHeights(w, 10)) {
        const api = await listAt('', h)
        for (const r of api) {
          const row = liveRows(h).find((x) => mkey(x) === akey(r)) as FgRow
          expect({ k: akey(r), h, p: r.allowance_present }).toEqual({ k: akey(r), h, p: present(row, h) })
        }
      }
    })

    it('available_fee_spend is null when the flag is false, else read from the allowance by its type (rules 1-3)', async () => {
      for (const r of await listAt('')) {
        if (!r.allowance_present) {
          expect(r.available_fee_spend).toBeNull()
          continue
        }
        expect(r.allowance === null || typeof r.allowance === 'object').toBe(true)
        if (r.allowance === null) expect(r.available_fee_spend).toBeNull()
      }
    })

    it('a grant at a height before it existed is absent, and its predecessor shows REPLACED/REVOKED with the markers', async () => {
      for (const r of w.fg.filter((x) => x.del)) {
        const d = r.del as NonNullable<FgRow['del']>
        if (d.height > last) continue
        const before = await listAt('include_deleted=true', d.height - 1 >= w.firstHeight ? d.height - 1 : d.height)
        const mine = before.find((x) => akey(x) === mkey(r) && x.granted_height === String(r.granted_height))
        if (d.height - 1 >= w.firstHeight && r.granted_height <= d.height - 1) expect(mine?.deleted).toBe(false)
        const after = await listAt('include_deleted=true', d.height)
        const gone = after.find((x) => akey(x) === mkey(r) && x.granted_height === String(r.granted_height))
        expect(gone?.deleted).toBe(true)
        expect(gone?.end_reason).toBe(d.reason)
        expect(gone?.deleted_height).toBe(String(d.height))
      }
    })
  })

  describe('chain-proxied allowance', () => {
    itFake('the allowance is asked from the node at the response block, and only the allowance route', async () => {
      // a node answer of a past block is kept by the proxy, so the API under test starts with an empty cache
      const fresh = await startApi(fx.db, { proxy: fx.node })
      try {
        fx.node.reset()
        const h = last
        expectOk(await getAt({ api: fresh }, `${L}?limit=1024`, h))
        for (const c of fx.node.calls) {
          expect(c.route).toBe('allowance')
          expect(c.height).toBe(String(h))
        }
        const asked = liveRows(h).filter((r) => present(r, h)).length
        if (asked > 0) expect(fx.node.calls.length).toBeGreaterThan(0)
      } finally {
        await fresh.close()
      }
    })

    itFake.each(['error', 'none'] as const)(
      'a node answering %s leaves allowance and available_fee_spend null with HTTP 200',
      async (mode) => {
        fx.node.reset()
        fx.node.modes.allowance = mode
        try {
          const api = await listAt('include_deleted=true')
          for (const r of api) {
            expect(r.allowance).toBeNull()
            expect(r.available_fee_spend).toBeNull()
          }
          const rows = await listAt('')
          const want = liveRows(last)
          expect(rows.length).toBe(want.length)
          for (const r of rows)
            expect(r.allowance_present).toBe(present(want.find((x) => mkey(x) === akey(r)) as FgRow, last))
        } finally {
          fx.node.reset()
        }
      }
    )

    itFake('a node that does not answer in time leaves the allowance null with HTTP 200', async () => {
      fx.node.reset()
      fx.node.modes.allowance = 'hang'
      try {
        const r = liveRows(last)[0]
        if (!r) return
        const rows = await listAt(`grantor_corporation_id=${r.grantor}&grantee=${r.grantee}`)
        expect(rows[0].allowance).toBeNull()
        expect(rows[0].available_fee_spend).toBeNull()
      } finally {
        fx.node.reset()
      }
    })

    it('the allowance is the Grant of the node: granter, grantee and its allowance with an @type', async () => {
      for (const r of await listAt('')) {
        if (r.allowance === null) continue
        expect(r.allowance.granter).toBe(r.granter)
        expect(r.allowance.grantee).toBe(r.grantee)
        expect(r.allowance.allowance['@type']).toMatch(/^\/cosmos\.feegrant\.v1beta1\./)
      }
    })
  })
})
