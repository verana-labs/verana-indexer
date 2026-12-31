// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-TD-QRY-3 Get Trust Deposit History (spec L2969-2996) and IDX-TD-QRY-6 Get Participation Trust Deposit History
// (spec L3102-3134) with the items of mints, slashes, repayments and exclusions
import { checkItem } from '../m1b/_expect'
import { loadRecording } from '../m1b/_recording'
import {
  alive,
  at,
  close,
  expectOk,
  expectProblem,
  type Fx,
  get,
  getAt,
  open,
  ptdKey,
  unknownParameter,
} from './_fixture'
import { expectItemsLike } from './_items'
import type { PtdRow } from './_model'
import { WITH_PTD, WITH_TD, worldOf } from './_worlds'

jest.setTimeout(300_000)

const TD_EVENTS = [
  'mint_trust_units',
  'slash_participation_trust_deposit',
  'slash_trust_deposit',
  'repay_slash',
  'set_corporation_exclusion',
]
const PTD_EVENTS = [
  'mint_trust_units',
  'slash_participation_trust_deposit',
  'repay_slash',
  'set_participation_exclusion',
  'start_onboarding',
  'create_root_accreditation',
  'self_create_accreditation',
  'revoke_accreditation',
  'withdraw_onboarding_request',
  'expire_accreditation',
]

describe.each(WITH_TD())('TD-QRY-3 $name', (ds) => {
  const w = worldOf(ds)
  const recs = ds.files.map((f) => loadRecording(f))
  const last = w.lastHeight
  const H = '/v5/trust-deposit/history'
  let fx: Fx
  const corps = [...w.td.keys()].sort((a, b) => Number(a) - Number(b))
  const own = (c: string, h = last) =>
    w.items.filter((i) => i.entity_type === 'TRUST_DEPOSIT' && i.entity_key === c && i.height <= h)

  beforeAll(async () => {
    fx = await open(ds, 'tdhis')
    await alive(fx, `${H}/${corps[0]}`)
  }, 600_000)
  afterAll(() => close(fx))

  const hist = (c: string, extra = '', h?: number) => getAt(fx, `${H}/${c}${extra ? `?${extra}` : ''}`, h)

  it('answers the history envelope for TRUST_DEPOSIT with the key and the response block', async () => {
    const body = expectOk(await hist(corps[0]))
    expect(Object.keys(body).sort()).toEqual(['activity', 'block_height', 'entity_key', 'entity_type'])
    expect(body.entity_type).toBe('TRUST_DEPOSIT')
    expect(body.entity_key).toBe(corps[0])
    expect(body.block_height).toBe(String(last))
  })

  it('each corporation holds exactly the items of the model, in full, newest first by default', async () => {
    for (const c of corps) {
      const body = expectOk(await hist(c, 'sort=id&limit=1024'))
      expectItemsLike(body.activity, own(c), `td ${c}`)
      for (const i of body.activity) checkItem(i, recs)
      expect(expectOk(await hist(c, 'limit=1024')).activity.map((i: any) => i.id)).toEqual(
        body.activity.map((i: any) => i.id).reverse()
      )
    }
  })

  it('L2985-2992 the items are the genesis seed and the five events of the table, nothing else', async () => {
    for (const c of corps) {
      for (const i of expectOk(await hist(c, 'limit=1024')).activity) {
        expect(i.entity_type).toBe('TRUST_DEPOSIT')
        expect(i.entity_key).toBe(c)
        if (i.origin === 'GENESIS') {
          expect(i.event).toBeNull()
          expect(i.msg).toBeNull()
        } else {
          expect(TD_EVENTS).toContain(i.event.type)
          expect(['TX', 'PROPOSAL']).toContain(i.origin)
        }
        expect(i.event?.type).not.toBe('close_epoch')
        expect(i.event?.type).not.toBe('set_participation_exclusion')
      }
    }
  })

  it('the message of an item names its event: mint under the closing message, the ecosystem slash, the network slash, the repayment, the exclusion', async () => {
    const names: Record<string, string[]> = {
      slash_participation_trust_deposit: ['MsgSlashParticipationTrustDeposit'],
      slash_trust_deposit: ['MsgSlashTrustDeposit'],
      repay_slash: ['MsgRepaySlash'],
      set_corporation_exclusion: ['MsgSetCorporationExclusion'],
      mint_trust_units: ['MsgValidateOnboarding', 'MsgRecordCredentialIssuance', 'MsgRecordCredentialPresentation'],
    }
    for (const c of corps)
      for (const i of expectOk(await hist(c, 'limit=1024')).activity)
        if (i.event) expect(names[i.event.type]).toContain(i.msg)
  })

  it('a creation item holds the key and the ledger it starts with; a later item only the ledger fields it changes', async () => {
    for (const c of corps) {
      const items = expectOk(await hist(c, 'sort=id&limit=1024')).activity
      for (const [n, i] of items.entries()) {
        if (i.origin === 'GENESIS') {
          expect(i.changes.corporation_id).toBe(c)
          expect(i.previous).toEqual({})
        } else if (n === 0) {
          expect(i.changes.corporation_id).toBe(c)
          expect(i.previous).toEqual({})
        } else {
          expect(i.changes).not.toHaveProperty('corporation_id')
          for (const k of Object.keys(i.changes))
            expect(['tu', 'fiat_cost', 'unrepaid_slash', 'unrepaid_fiat', 'slash_count', 'excluded']).toContain(k)
          expect(Object.keys(i.previous).sort()).toEqual(Object.keys(i.changes).sort())
        }
        expect(i.changes).not.toHaveProperty('fiat_value')
        expect(i.changes).not.toHaveProperty('barred')
      }
    }
  })

  it('an ecosystem slash and its repayment change the corporation tu and fiat_cost only, never its debt', async () => {
    for (const c of corps) {
      for (const i of expectOk(await hist(c, 'limit=1024')).activity) {
        if (i.event?.type === 'slash_participation_trust_deposit')
          expect(Object.keys(i.changes).sort()).toEqual(['fiat_cost', 'tu'])
        if (i.event?.type === 'repay_slash' && i.attributes.vs_id !== undefined)
          expect(Object.keys(i.changes).sort()).toEqual(['fiat_cost', 'tu'])
      }
    }
  })

  it('the decline of the peg at an epoch close writes no item of the deposit', async () => {
    const closes = new Set(w.epochs.map((e) => String(e.height)))
    for (const c of corps) {
      for (const i of expectOk(await hist(c, 'limit=1024')).activity) {
        if (closes.has(i.height)) expect(i.origin).not.toBe('END_BLOCK')
      }
    }
  })

  it('At-Block-Height cuts the timeline; a corporation with no deposit at or before the block is 404', async () => {
    for (const c of corps.slice(0, 20)) {
      const first = (w.td.get(c) as { createdHeight: number }).createdHeight
      if (first > w.firstHeight) expectProblem(await hist(c, '', first - 1), 404)
      for (const h of [...new Set(own(c).map((i) => i.height))].slice(0, 10)) {
        const got = expectOk(await hist(c, 'sort=id&limit=1024', h))
        expect(got.activity.length).toBe(own(c, h).length)
        expect(got.block_height).toBe(String(h))
      }
    }
  })

  it('limit, min_id, max_id and sort apply to the timeline', async () => {
    const c = corps.find((k) => own(k).length >= 3)
    if (!c) return
    const up = expectOk(await hist(c, 'sort=id')).activity.map((i: any) => i.id)
    expect(expectOk(await hist(c, 'sort=id&limit=1')).activity.map((i: any) => i.id)).toEqual([up[0]])
    expect(expectOk(await hist(c, `sort=id&min_id=${up[1]}`)).activity.map((i: any) => i.id)).toEqual(up.slice(1))
    expect(expectOk(await hist(c, `max_id=${up[2]}`)).activity.map((i: any) => i.id)).toEqual(up.slice(0, 2).reverse())
  })

  describe('errors', () => {
    it('404 for a corporation that never had a deposit', async () => {
      expectProblem(await hist('999999'), 404)
    })

    it.each(['abc', '0', '-1', '1.5', '01'])('400 for the corporation %s', async (id) => {
      expectProblem(await hist(id), 400)
    })

    it.each([
      'limit=0',
      'limit=1025',
      'sort=name',
      'min_id=abc',
      'nope=1',
      'include_deleted=true',
    ])('400 for %s', async (q) => {
      expectProblem(await hist(corps[0], q), 400)
    })

    it('400 for At-Block-Height 0', async () => {
      expectProblem(await get(fx.api, `${H}/${corps[0]}`, at(0)), 400)
    })
  })
})

describe.each(WITH_PTD())('TD-QRY-6 with the ledger items $name', (ds) => {
  const w = worldOf(ds)
  const recs = ds.files.map((f) => loadRecording(f))
  const last = w.lastHeight
  const H = '/v5/trust-deposit/participation-history'
  let fx: Fx
  const q = (r: Pick<PtdRow, 'vs' | 'schema' | 'role'>) => `vs_id=${r.vs}&schema_id=${r.schema}&role=${r.role}`
  const own = (key: string, h = last) =>
    w.items.filter((i) => i.entity_type === 'PARTICIPATION_TRUST_DEPOSIT' && i.entity_key === key && i.height <= h)
  const keys = [...new Map(w.ptd.map((r) => [ptdKey(r), r])).values()]
  const withItems = keys.filter((r) => own(ptdKey(r)).length > 0)

  beforeAll(async () => {
    fx = await open(ds, 'ptdhis')
    await alive(fx, `${H}?${q(withItems[0])}`)
  }, 600_000)
  afterAll(() => close(fx))

  const hist = (r: Pick<PtdRow, 'vs' | 'schema' | 'role'>, extra = '', h?: number) =>
    getAt(fx, `${H}?${q(r)}${extra ? `&${extra}` : ''}`, h)

  it('each key holds the items of every row of the key in full: ids, ledger, exclusion and the end marker', async () => {
    for (const r of withItems) {
      const body = expectOk(await hist(r, 'sort=id&limit=1024'))
      expectItemsLike(body.activity, own(ptdKey(r)), `ptd ${ptdKey(r)}`)
      for (const i of body.activity) checkItem(i, recs)
    }
  })

  it('L3118-3128 the events of the table are items of the participation, and nothing else', async () => {
    for (const r of withItems)
      for (const i of expectOk(await hist(r, 'limit=1024')).activity) {
        if (i.origin === 'GENESIS') continue
        expect(PTD_EVENTS).toContain(i.event.type)
        expect(i.event.type).not.toBe('slash_trust_deposit')
        expect(i.event.type).not.toBe('set_corporation_exclusion')
      }
  })

  it('the message of an item: a mint under its closing message, the cascade revoke under the slash message', async () => {
    for (const r of withItems)
      for (const i of expectOk(await hist(r, 'limit=1024')).activity) {
        if (i.event?.type === 'slash_participation_trust_deposit')
          expect(i.msg).toBe('MsgSlashParticipationTrustDeposit')
        if (i.event?.type === 'repay_slash') expect(i.msg).toBe('MsgRepaySlash')
        if (i.event?.type === 'set_participation_exclusion') expect(i.msg).toBe('MsgSetParticipationExclusion')
        if (i.event?.type === 'mint_trust_units')
          expect(['MsgValidateOnboarding', 'MsgRecordCredentialIssuance', 'MsgRecordCredentialPresentation']).toContain(
            i.msg
          )
      }
  })

  it('a slash item holds the ledger it moves: tu, fiat_cost, the debt, the count and exclude; a repayment zeroes the debt', async () => {
    for (const r of withItems)
      for (const i of expectOk(await hist(r, 'limit=1024')).activity) {
        if (i.event?.type === 'slash_participation_trust_deposit') {
          for (const k of ['tu', 'fiat_cost', 'unrepaid_slash', 'unrepaid_fiat', 'slash_count'])
            expect(i.changes).toHaveProperty(k)
          expect(i.changes.slash_count).toBe((i.previous.slash_count ?? 0) + 1)
        }
        if (i.event?.type === 'repay_slash') {
          expect(i.changes.unrepaid_slash).toBe('0.000000000000000000')
          expect(i.changes.unrepaid_fiat).toBe('0.000000000000000000')
        }
        if (i.event?.type === 'set_participation_exclusion')
          expect(i.changes.excluded).toBe(i.attributes.excluded === 'true')
      }
  })

  it('a mint that creates the deposit is its creation item: the key, the units and the cost', async () => {
    for (const r of withItems) {
      const first = expectOk(await hist(r, 'sort=id&limit=1')).activity[0]
      if (first.event?.type !== 'mint_trust_units') continue
      expect(first.previous).toEqual({})
      expect([first.changes.vs_id, first.changes.schema_id, first.changes.role]).toEqual([r.vs, r.schema, r.role])
      expect(first.changes.tu).toBe(first.attributes.minted_tu)
      expect(first.changes.fiat_cost).toBe(first.attributes.minted_fiat)
    }
  })

  it('an item that empties the deposit carries the end marker; an exclusion that is lifted can be that item', async () => {
    for (const r of withItems)
      for (const i of expectOk(await hist(r, 'limit=1024')).activity)
        if (i.changes.deleted === true) {
          expect(['EMPTIED', 'GENESIS_REMOVED']).toContain(i.changes.end_reason)
          expect(i.changes.deleted_height).toBe(i.height)
        }
  })

  it('the peg decline and the ecosystem bar write no item of the participation', async () => {
    for (const r of withItems)
      for (const i of expectOk(await hist(r, 'limit=1024')).activity) {
        expect(i.entity_type).toBe('PARTICIPATION_TRUST_DEPOSIT')
        expect(i.event?.type).not.toBe('close_epoch')
      }
  })

  // TD-QRY-6 lists no parameter beyond the key (L3102-3110)
  it.each(['for_corporation_id=1', 'trust_data=summary'])('400 for the unknown parameter in %s', async (extra) => {
    const res = await hist(withItems[0], extra)
    expectProblem(res, 400)
    expect(res.json.detail).toBe(unknownParameter(extra.split('=')[0]))
  })
})
