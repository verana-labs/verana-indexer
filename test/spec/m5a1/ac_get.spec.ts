// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-AC-QRY-1 Get Accreditation (spec L2504-2600)
import { acJson, expectLike, joinsAt } from './_expected'
import {
  alive,
  around,
  at,
  close,
  enc,
  expectOk,
  expectProblem,
  type Fx,
  get,
  getAt,
  notAvailable,
  open,
  probeHeights,
  shape,
} from './_fixture'
import type { AcRow } from './_model'
import { WITH_AC, WITHOUT_AC, worldOf } from './_worlds'

jest.setTimeout(300_000)

const G = '/v5/accreditation/get'

describe.each(WITH_AC())('AC-QRY-1 $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'acget')
    await alive(fx, `${G}/${[...w.ac.keys()][0]}`)
  }, 600_000)
  afterAll(() => close(fx))

  const byId = (id: string, h?: number) => getAt(fx, `${G}/${id}`, h)
  const expected = async (r: AcRow, h: number) => {
    const st = w.stateOf(r, h)
    return acJson(w, r, h, await joinsAt(fx, h, [st.schema_id]))
  }

  describe('L2504-2530 the response', () => {
    it('answers { accreditation, block_height } with the response block', async () => {
      const id = [...w.ac.keys()][0]
      const body = expectOk(await byId(id))
      expect(Object.keys(body).sort()).toEqual(['accreditation', 'block_height'])
      expect(body.block_height).toBe(String(last))
      expect(expectOk(await byId(id, last)).block_height).toBe(String(last))
    })

    it('every accreditation holds exactly the registry fields of the object, and its participation those of the summary', async () => {
      for (const id of w.ac.keys()) {
        const a = expectOk(await byId(id)).accreditation
        shape('Accreditation', a)
        if (a.participation !== null) shape('ParticipationSummary', a.participation)
      }
    })

    it.each(
      probeHeights(w, 12).map((h) => [h])
    )('every accreditation at height %i has the model state, joins and marker', async (h) => {
      for (const r of w.acAt(h))
        expectLike(expectOk(await byId(r.id, h)).accreditation, await expected(r, h), `${r.id}@${h}`)
    })

    it('every accreditation of the last block has the model state, the ended ones with their marker', async () => {
      for (const r of w.ac.values()) {
        const a = expectOk(await byId(r.id)).accreditation
        expectLike(a, await expected(r, last), `${r.id}@${last}`)
        expect(a.deleted).toBe(!w.liveAt(r.end, last))
      }
    })

    it('At-Block-Height across the start, validation, renewal, withdrawal, revocation, window change and expiry of each entry', async () => {
      for (const r of w.ac.values()) {
        const own = w.items
          .filter((i) => i.entity_type === 'ACCREDITATION' && i.entity_key === r.id)
          .map((i) => i.height)
        const ends = r.end ? [r.end.height, ...(r.end.swept !== null ? [r.end.swept] : [])] : []
        for (const h of around(w, [...own, ...ends])) {
          if (r.createdHeight > h) continue
          expectLike(expectOk(await byId(r.id, h)).accreditation, await expected(r, h), `${r.id}@${h}`)
        }
      }
    })

    it('404 before the block that created the entry, and 404 for an id that never existed', async () => {
      for (const r of w.ac.values()) {
        if (r.createdHeight > w.firstHeight) expectProblem(await byId(r.id, r.createdHeight - 1), 404)
      }
      expectProblem(await byId('999999'), 404)
      expectProblem(await byId('18446744073709551615'), 404)
    })

    it('a deleted entry answers 200 with its last state and the six marker fields; a live one has deleted false and the rest null', async () => {
      for (const r of w.ac.values()) {
        const a = expectOk(await byId(r.id)).accreditation
        if (w.liveAt(r.end, last)) {
          expect([a.deleted, a.deleted_at, a.deleted_height, a.swept_height, a.end_reason, a.deleted_tx_hash]).toEqual([
            false,
            null,
            null,
            null,
            null,
            null,
          ])
        } else {
          expect(a.deleted).toBe(true)
          expect(a.end_reason).toBe((r.end as any).reason)
          expect(a.deleted_height).toBe(String((r.end as any).height))
        }
      }
    })

    it('modified is the block time of the latest item of the entry, adjusted that of the latest effective_until change', async () => {
      for (const r of w.ac.values()) {
        const a = expectOk(await byId(r.id)).accreditation
        expect(a.modified).toBe(w.lastItemTime('ACCREDITATION', r.id, last))
        expect(a.adjusted).toBe(w.lastItemTime('ACCREDITATION', r.id, last, 'set_accreditation_effective_until'))
      }
    })

    it('validate_onboarding is no adjustment: an entry never given a new effective_until has adjusted null', async () => {
      const never = [...w.ac.values()].filter(
        (r) => !w.items.some((i) => i.entity_key === r.id && i.type === 'set_accreditation_effective_until')
      )
      for (const r of never) expect(expectOk(await byId(r.id)).accreditation.adjusted).toBeNull()
    })

    it('the joins follow the entries: vid at the block, owner of the entry, ecosystem of the schema, validator entry and its owner', async () => {
      for (const r of w.ac.values()) {
        const a = expectOk(await byId(r.id)).accreditation
        const v = w.rowOf(w.stateOf(r, last).validator_accreditation_id)
        expect(a.validator_vs_id).toBe(v ? w.stateOf(v, last).vs_id : null)
        expect(a.validator_corporation_id).toBe(v ? w.ownerOf(w.stateOf(v, last).vs_id) : null)
        expect(a.corporation_id).toBe(w.ownerOf(a.vs_id))
      }
    })
  })

  describe('R1 encodings', () => {
    const time = /^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$/
    const itemTime = /^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{3}|\.[0-9]{6}|\.[0-9]{9})?Z$/
    const int = /^(0|[1-9][0-9]*)$/
    const id = /^[1-9][0-9]*$/
    const dec18 = /^[0-9]+\.[0-9]{18}$/

    it('ids are strings, fees are integer strings, discounts have 18 fraction digits, times are whole seconds with Z', async () => {
      for (const k of w.ac.keys()) {
        const a = expectOk(await byId(k)).accreditation
        for (const f of ['id', 'schema_id', 'vs_id', 'corporation_id', 'ecosystem_id']) expect(a[f]).toMatch(id)
        for (const f of [
          'validation_fees',
          'issuance_fees',
          'verification_fees',
          'onboarding_fees',
          'onboarding_deposit',
        ])
          expect(a[f]).toMatch(int)
        for (const f of ['issuance_fee_discount', 'verification_fee_discount']) expect(a[f]).toMatch(dec18)
        if (a.vua_reward_rate !== null) expect(a.vua_reward_rate).toMatch(dec18)
        for (const f of ['created', 'onboarding_last_state_change']) expect(a[f]).toMatch(time)
        for (const f of ['effective_from', 'effective_until', 'onboarding_exp'])
          if (a[f] !== null) expect(a[f]).toMatch(time)
        // L1034-1057: EXPIRED ends at `effective_until` (whole seconds); the other reasons end at the block time, which
        // keeps its sub-second part (L47)
        if (a.deleted_at !== null) expect(a.deleted_at).toMatch(a.end_reason === 'EXPIRED' ? time : itemTime)
        expect(a.modified).toMatch(itemTime)
        if (a.adjusted !== null) expect(a.adjusted).toMatch(itemTime)
        if (a.validator_accreditation_id !== null) expect(a.validator_accreditation_id).toMatch(id)
        if (a.deleted_height !== null) expect(a.deleted_height).toMatch(id)
        if (a.swept_height !== null) expect(a.swept_height).toMatch(id)
        expect(['PENDING', 'VALIDATED']).toContain(a.onboarding_state)
        expect(['ISSUER', 'VERIFIER', 'ISSUER_GRANTOR', 'VERIFIER_GRANTOR', 'ECOSYSTEM', 'HOLDER']).toContain(a.role)
        expect(typeof a.deleted).toBe('boolean')
        expect(typeof a.onboarding_funding_account).toBe('string')
        expect(typeof a.onboarding_summary_digest).toBe('string')
      }
    })

    it('a root has no validator: validator_accreditation_id, validator_vs_id and validator_corporation_id are null', async () => {
      for (const r of w.ac.values()) {
        const a = expectOk(await byId(r.id)).accreditation
        if (a.role !== 'ECOSYSTEM') continue
        expect([a.validator_accreditation_id, a.validator_vs_id, a.validator_corporation_id]).toEqual([
          null,
          null,
          null,
        ])
      }
    })
  })

  describe('R27 fields and parameters of later milestones', () => {
    it.each([
      'accreditation_state',
      'renewal_pending',
      'active',
      'recognized',
      'excluded_above',
      'barred',
      'creation_path',
      'corporation_available_actions',
      'validator_available_actions',
      'controller_available_actions',
      'available_actions',
      'unavailable_actions',
      'children',
      'resolved_names',
      'issued',
      'verified',
      'ecosystem_slash_events',
      'tu',
      'trust_data',
    ])('%s is absent, not null', async (f) => {
      const id = [...w.ac.keys()][0]
      expect(Object.hasOwn(expectOk(await byId(id)).accreditation, f)).toBe(false)
    })

    it.each([
      'trust_data=summary',
      'trust_sections=services',
      'trust_service_types=LinkedDomains',
      'for_corporation_id=1',
    ])('400 naming the parameter for %s', async (q) => {
      const id = [...w.ac.keys()][0]
      const res = await get(fx.api, `${G}/${id}?${q}`)
      expectProblem(res, 400)
      expect(res.json.detail).toBe(notAvailable(q.split('=')[0]))
    })
  })

  describe('errors', () => {
    it.each(['abc', '0', '-1', '1.5', '01', '1e3', '18446744073709551616', '%20'])('400 for the id %s', async (id) => {
      expectProblem(await get(fx.api, `${G}/${id}`), 400)
    })

    it('400 for an unknown parameter and for At-Block-Height 0', async () => {
      const id = [...w.ac.keys()][0]
      expectProblem(await get(fx.api, `${G}/${id}?nope=1`), 400)
      expectProblem(await get(fx.api, `${G}/${id}`, at(0)), 400)
    })
  })
})

describe.each(WITHOUT_AC().slice(0, 1))('AC-QRY-1 with no accreditation $name', (ds) => {
  let fx: Fx
  beforeAll(async () => {
    fx = await open(ds, 'acget0')
  }, 600_000)
  afterAll(() => close(fx))

  it('404 for any id, 400 for a malformed one', async () => {
    expectProblem(await getAt(fx, `${G}/1`), 404)
    expectProblem(await getAt(fx, `${G}/${enc('x')}`), 400)
  })
})
