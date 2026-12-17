// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The delegation parts of Corporation (L1755-1782), CO-QRY-2 sponsor_corporation_id, CO-QRY-3 and VS-QRY-3 vocabulary, the VS fee_allowance (L1455)

import { checkItem } from '../m1b/_expect'
import { loadRecording } from '../m1b/_recording'
import {
  alive,
  close,
  expectOk,
  expectProblem,
  type Fx,
  getAt,
  open,
  pages,
  probeHeights,
  shape,
  vsEntries,
} from './_fixture'
import type { Item } from './_model'
import { DATASETS, parseNs } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(300_000)

const CO = '/v5/corporation/get'
const COL = '/v5/corporation/list'
const COH = '/v5/corporation/history'
const VS = '/v5/verifiable-service/get'
const VSH = '/v5/verifiable-service/history'
const FG = '/v5/delegation/fee-grants'

describe.each(DATASETS)('Corporation and VerifiableService fields of delegation $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  const recs = ds.files.map((f) => loadRecording(f))
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'cov')
    await alive(fx, `${CO}/1`)
  }, 600_000)
  afterAll(() => close(fx))

  const corpIds = [...w.corps.keys()].sort((a, b) => Number(a) - Number(b))
  const sponsorOf = (id: string, h: number) => w.sponsorOf(id, h)
  const liveCorps = (h: number) => corpIds.filter((id) => (w.corps.get(id)?.created_height ?? 0) <= h)
  const corp = async (id: string, h?: number) => expectOk(await getAt(fx, `${CO}/${id}`, h)).corporation

  describe('Corporation', () => {
    it.each(
      probeHeights(w, 8).map((h) => [h])
    )('sponsor_corporation_id, sponsorship_active and delegate_count of every corporation at height %i', async (h) => {
      for (const id of liveCorps(h)) {
        const c = await corp(id, h)
        expect({ id, sponsor: c.sponsor_corporation_id }).toEqual({ id, sponsor: sponsorOf(id, h) })
        expect({ id, active: c.sponsorship_active }).toEqual({ id, active: w.sponsorshipActive(id, h) })
        expect({ id, n: c.delegate_count }).toEqual({ id, n: w.delegateCount(id, h) })
      }
    })

    it('the object holds exactly the registry fields of the object', async () => {
      for (const id of corpIds.slice(0, 12)) shape('Corporation', await corp(id), ['versions'])
    })

    it('E7 sponsor_corporation_id is a decimal string or null, delegate_count a number, sponsorship_active a boolean', async () => {
      for (const id of corpIds.slice(0, 20)) {
        const c = await corp(id)
        if (c.sponsor_corporation_id !== null) expect(c.sponsor_corporation_id).toMatch(/^[1-9][0-9]*$/)
        expect(typeof c.delegate_count).toBe('number')
        expect(typeof c.sponsorship_active).toBe('boolean')
        if (c.sponsor_corporation_id === null) expect(c.sponsorship_active).toBe(false)
      }
    })

    it('L1777 delegate_count counts the live entries of the corporation, expired ones included', async () => {
      for (const h of probeHeights(w, 6)) {
        const list = await pages(fx, '/v5/delegation/delegate-authorizations', 'delegate_authorizations', '', {
          'At-Block-Height': String(h),
        })
        for (const id of liveCorps(h).slice(0, 15)) {
          expect((await corp(id, h)).delegate_count).toBe(list.filter((r) => r.corporation_id === id).length)
        }
      }
    })

    it('L1770 sponsorship_active is false when the elected sponsorship is revoked, expired or missing', async () => {
      for (const h of probeHeights(w, 8)) {
        for (const id of liveCorps(h)) {
          const s = sponsorOf(id, h)
          if (s === null) continue
          const sp = expectOk(
            await getAt(
              fx,
              `/v5/delegation/sponsorships?sponsor_corporation_id=${s}&sponsored_corporation_id=${id}&limit=1`,
              h
            )
          ).sponsorships[0]
          expect({ id, h, a: (await corp(id, h)).sponsorship_active }).toEqual({ id, h, a: sp ? sp.active : false })
        }
      }
    })
  })

  describe('CO-QRY-2 sponsor_corporation_id', () => {
    it('keeps the corporations that elected the sponsor at the response block', async () => {
      const sponsors = [
        ...new Set([...w.corps.values()].flatMap((c) => c.sponsor.values).filter((s): s is string => s !== null)),
      ]
      for (const h of probeHeights(w, 6)) {
        for (const s of [...sponsors.slice(0, 4), '999999']) {
          const body = expectOk(await getAt(fx, `${COL}?sponsor_corporation_id=${s}&limit=1024`, h))
          expect(body.corporations.map((c: any) => c.id).sort()).toEqual(
            liveCorps(h)
              .filter((id) => sponsorOf(id, h) === s)
              .sort()
          )
          for (const c of body.corporations) expect(c.sponsor_corporation_id).toBe(s)
        }
      }
    })

    it('combines with other filters by AND', async () => {
      const s = [...w.corps.values()].map((c) => c.sponsor.at(last)).find((x) => x !== null)
      if (!s) return
      const all = expectOk(await getAt(fx, `${COL}?sponsor_corporation_id=${s}&limit=1024`)).corporations
      const council = expectOk(
        await getAt(fx, `${COL}?sponsor_corporation_id=${s}&council_member=true&limit=1024`)
      ).corporations
      expect(council.map((c: any) => c.id)).toEqual(all.filter((c: any) => c.council_member).map((c: any) => c.id))
    })

    it.each([
      'sponsor_corporation_id=abc',
      'sponsor_corporation_id=-1',
      'sponsor_corporation_id=1.5',
      'sponsor_corporation_id=',
    ])('400 for %s', async (q) => {
      expectProblem(await getAt(fx, `${COL}?${q}`), 400)
    })
  })

  describe('CO-QRY-3 vocabulary', () => {
    const items = (id: string): Item[] =>
      w.items.filter(
        (i) =>
          i.entity_type === 'CORPORATION' &&
          i.entity_key === id &&
          (i.type === 'set_sponsor' || i.type === 'revoke_sponsorship')
      )

    it('set_sponsor and the sponsor-clearing revoke_sponsorship are items of the corporation with their message names', async () => {
      const ids = [
        ...new Set(
          w.items
            .filter(
              (i) => i.entity_type === 'CORPORATION' && (i.type === 'set_sponsor' || i.type === 'revoke_sponsorship')
            )
            .map((i) => i.entity_key)
        ),
      ]
      for (const id of ids) {
        const body = await pagesOf(`${COH}/${id}`)
        const got = body.filter(
          (i) => i.event && (i.event.type === 'set_sponsor' || i.event.type === 'revoke_sponsorship')
        )
        const want = items(id)
        expect(got.map((i) => `${i.height}|${i.tx_hash}|${i.event.type}`).sort()).toEqual(
          want.map((i) => `${i.height}|${i.tx_hash}|${i.type}`).sort()
        )
        for (const i of got) {
          checkItem(i, recs)
          expect(i.entity_type).toBe('CORPORATION')
          expect(i.entity_key).toBe(id)
          expect(i.msg).toBe(i.event.type === 'set_sponsor' ? 'MsgSetSponsor' : 'MsgRevokeSponsorship')
          const m = want.find((x) => String(x.height) === i.height && x.tx_hash === i.tx_hash) as Item
          expect(i.changes.sponsor_corporation_id).toBe(m.changes.sponsor_corporation_id)
          if (m.previous) expect(i.previous.sponsor_corporation_id).toBe(m.previous.sponsor_corporation_id)
          for (const k of Object.keys(i.changes)) expect(['sponsor_corporation_id', 'modified']).toContain(k)
        }
      }
    })

    it('entity_types=CORPORATION keeps them and a revoke without sponsor_cleared adds no CORPORATION item', async () => {
      for (const id of corpIds) {
        const body = await pagesOf(`${COH}/${id}`, 'entity_types=CORPORATION')
        const got = body.filter(
          (i) => i.event && (i.event.type === 'set_sponsor' || i.event.type === 'revoke_sponsorship')
        )
        expect(got.length).toBe(items(id).length)
      }
    })

    it('the sponsor of a corporation follows its items: the last item at or before a block gives the value', async () => {
      for (const id of corpIds.slice(0, 20)) {
        for (const h of probeHeights(w, 6)) {
          // a corporation has no history at a block before it exists (404)
          if (!liveCorps(h).includes(id)) continue
          const body = await pagesOf(`${COH}/${id}`, 'sort=id', h)
          const last_ = [...body].reverse().find((i) => i.changes && 'sponsor_corporation_id' in i.changes)
          if (!last_) continue
          expect((await corp(id, h)).sponsor_corporation_id).toBe(last_.changes.sponsor_corporation_id)
        }
      }
    })
  })

  describe('VerifiableService', () => {
    const present = (h: number) => w.fgAt(h).filter((r) => r.kind === 'VS_ACCOUNT' && w.liveAt(r.del, h))

    it.each(
      probeHeights(w, 6).map((h) => [h])
    )('fee_allowance of an entry is the live VS_ACCOUNT grant of its corporation and vs_account, as the list gives it, at height %i', async (h) => {
      const entries = await vsEntries(fx, h)
      const grants = await pages(fx, FG, 'fee_grants', 'kind=VS_ACCOUNT', { 'At-Block-Height': String(h) })
      for (const v of entries) {
        const want =
          v.vs_account === ''
            ? null
            : (grants.find((g) => g.grantor_corporation_id === v.corporation_id && g.grantee === v.vs_account) ?? null)
        expect({ id: v.id, fa: v.fee_allowance }).toEqual({ id: v.id, fa: want })
      }
      expect(present(h).length).toBe(grants.length)
    })

    it('a get answers the same embed as the list', async () => {
      const entries = (await vsEntries(fx, last)).filter((v) => v.vs_account !== '')
      for (const v of entries.slice(0, 30)) {
        expect(Object.hasOwn(v, 'fee_allowance')).toBe(true)
        const g = expectOk(await getAt(fx, `${VS}/${v.id}`)).verifiable_service
        expect(g.fee_allowance).toEqual(v.fee_allowance)
      }
    })

    it('the embed holds vs_ids of the entries sharing the vs_account and the grant spend_limit is their sum', async () => {
      const entries = await vsEntries(fx, last)
      for (const v of entries) {
        expect(Object.hasOwn(v, 'fee_allowance')).toBe(true)
        if (!v.fee_allowance) continue
        const sharing = entries.filter(
          (x) => x.corporation_id === v.corporation_id && x.vs_account === v.vs_account && x.fee_spend_limit.length > 0
        )
        expect(v.fee_allowance.vs_ids).toEqual(sharing.map((x) => x.id).sort((a, b) => Number(a) - Number(b)))
        const sum = new Map<string, bigint>()
        for (const x of sharing)
          for (const c of x.fee_spend_limit) sum.set(c.denom, (sum.get(c.denom) ?? 0n) + BigInt(c.amount))
        const got = new Map<string, bigint>(
          (v.fee_allowance.spend_limit as any[]).map((c) => [c.denom, BigInt(c.amount)])
        )
        expect([...got.entries()].sort()).toEqual([...sum.entries()].sort())
      }
    })

    it('the VS object holds exactly the registry fields of the object', async () => {
      for (const v of (await vsEntries(fx, last)).slice(0, 25)) shape('VerifiableService', v, ['budget'])
    })

    it('an entry with no vs_account has fee_allowance null', async () => {
      for (const v of await vsEntries(fx, last)) if (v.vs_account === '') expect(v.fee_allowance).toBeNull()
    })
  })

  describe('VS-QRY-3 vocabulary', () => {
    const items = (): Item[] =>
      w.items.filter(
        (i) =>
          i.entity_type === 'VERIFIABLE_SERVICE' &&
          (i.type === 'set_vs_account_authorization' || i.type === 'revoke_vs_account_authorization')
      )

    it('set_vs_account_authorization and revoke_vs_account_authorization are items of the entry, with no budget value in changes', async () => {
      const keys = [...new Set(items().map((i) => i.entity_key))]
      for (const id of keys) {
        const body = await pagesOf(`${VSH}/${id}`)
        const got = body.filter(
          (i) =>
            i.event &&
            (i.event.type === 'set_vs_account_authorization' || i.event.type === 'revoke_vs_account_authorization')
        )
        const want = items().filter((i) => i.entity_key === id)
        expect(got.map((i) => `${i.height}|${i.tx_hash}|${i.event.type}`).sort()).toEqual(
          want.map((i) => `${i.height}|${i.tx_hash}|${i.type}`).sort()
        )
        for (const i of got) {
          checkItem(i, recs)
          expect(i.entity_type).toBe('VERIFIABLE_SERVICE')
          expect(i.event.module).toBe('de')
          expect(['MsgRegisterVerifiableService', 'MsgUpdateVerifiableService', 'MsgCreateCorporation']).toContain(
            i.msg
          )
          if (i.event.type === 'revoke_vs_account_authorization') expect(i.msg).toBe('MsgUpdateVerifiableService')
          for (const k of Object.keys(i.changes)) expect(['modified']).toContain(k)
        }
      }
    })

    it('modified of an entry is at least the time of its latest item, de items included', async () => {
      for (const i of items().slice(0, 15)) {
        const v = expectOk(await getAt(fx, `${VS}/${i.entity_key}`, Math.min(i.height, last))).verifiable_service
        expect(parseNs(v.modified)).toBeGreaterThanOrEqual(w.timeNs(i.height))
      }
    })
  })

  async function pagesOf(path: string, query = '', h?: number): Promise<any[]> {
    return pages(fx, path, 'activity', query, h === undefined ? {} : { 'At-Block-Height': String(h) })
  }
})
