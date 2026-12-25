// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-VS-QRY-6 Check VS Account Message (L1754-1914), fees and debit. Ground truth is the recording: each exchange
// that the chain settled (the exchange records with their settlement transfers) is checked one block before it ran,
// with the node scripted to hold the entries the chain held. The method must predict what the chain debited, from
// which account, and that the message passes.
import { beneficiaries, checkOk, D18, E, MSG, type P, policyOf, scaled, type World, world } from './_check'
import { close, expectOk, type Fx, fresh, getAt, M6_FILES, open } from './_fixture'
import { sortCoins, spendAt, timeline } from './_spend'

jest.setTimeout(900_000)

let fx: Fx
let rows: any[] = []
let limits: Map<string, any[]>
const worlds = new Map<number, World>()

const worldAt = async (h: number): Promise<World> => {
  let w = worlds.get(h)
  if (!w) {
    w = await world(fx, h)
    worlds.set(h, w)
  }
  return w
}

const outflow = (r: any): bigint =>
  r.settlement.transfers
    .filter((t: any) => t.sender === r.settlement.funder)
    .flatMap((t: any) => t.amount)
    .reduce((s: bigint, c: any) => s + BigInt(c.amount), 0n)

function request(r: any): P {
  const p: P = {
    vs_id: r.payer_vs_id,
    msg_type: r.kind === 'ISSUANCE' ? MSG.ISS : MSG.PRES,
    schema_id: r.schema_id,
    gas_limit: 1000000,
  }
  if (r.issuer_accreditation_id) p.issuer_accreditation_id = r.issuer_accreditation_id
  else p.issuer_vs_id = r.issuer_vs_id
  if (r.kind === 'PRESENTATION') {
    if (r.verifier_accreditation_id) p.verifier_accreditation_id = r.verifier_accreditation_id
    else p.verifier_vs_id = r.verifier_vs_id
    if (r.presentation_digest) p.anchored = true
  } else if (r.credential_digest) p.credential_digest = r.credential_digest
  if (r.vua_issuer_accreditation_id) p.vua_issuer_accreditation_id = r.vua_issuer_accreditation_id
  return p
}

// The entries the chain paid: the ecosystem entry of the schema, and the issuer entry for a presentation
const payees = (w: World, r: any): any[] => {
  const eco = [...w.ac.values()].find((a: any) => a.schema_id === r.schema_id && a.role === 'ECOSYSTEM')
  const out = [eco]
  if (r.kind === 'PRESENTATION' && r.issuer_accreditation_id) out.push(w.ac.get(r.issuer_accreditation_id))
  return out
}

// sum of fee x (1 - discount), as a scaled integer
function trustFees(w: World, r: any, list: any[]): bigint {
  const field = r.kind === 'ISSUANCE' ? 'issuance_fees' : 'verification_fees'
  const dkey = r.kind === 'ISSUANCE' ? 'issuance_fee_discount' : 'verification_fee_discount'
  const ref = r.kind === 'ISSUANCE' ? r.issuer_accreditation_id : r.verifier_accreditation_id
  const d = ref ? scaled(w.ac.get(ref)[dkey]) : 0n
  let sum = 0n
  for (const a of list) sum += (BigInt(a[field]) * 10n ** 18n * (10n ** 18n - d)) / 10n ** 18n
  return sum
}

function script(w: World, r: any, list: any[]): void {
  fx.node.reset()
  for (const c of w.corps.values()) fx.node.setBalance(c.policy_address, { uvna: '1000000000000' })
  for (const v of w.vs.values()) if (v.vs_account) fx.node.setBalance(v.vs_account, { uvna: '1000000000000' })
  beneficiaries(fx, list)
  for (const v of w.vs.values()) {
    const l = spendAt(limits, v.id, Number(w.gas.block_height)) ?? []
    if (l.length > 0)
      fx.node.budgets.set(v.id, {
        vs_id: v.id,
        spend_limit: sortCoins(l),
        remaining_spend: sortCoins(l),
        expiration: null,
      })
  }
  for (const s of w.sponsorships) {
    if (!s.active) continue
    fx.node.sponsorships.set(`${s.sponsor_corporation_id}/${s.sponsored_corporation_id}`, {
      sponsor_corporation_id: s.sponsor_corporation_id,
      sponsored_corporation_id: s.sponsored_corporation_id,
      remaining_spend: sortCoins(s.spend_limit ?? []),
      expiration: null,
    })
  }
  void r
}

beforeAll(async () => {
  fx = await open('chkf', M6_FILES)
  rows = expectOk(await getAt(fx, '/v5/exchange-record/list?limit=100&settlement=true&sort=id')).exchange_records
  limits = timeline(M6_FILES)
})
afterAll(async () => close(fx))

describe('the recording holds what the cases rely on', () => {
  it('has the settled exchanges', () => {
    expect(rows.length).toBeGreaterThanOrEqual(46)
    expect(rows.every((r: any) => r.settlement)).toBe(true)
    expect(new Set(rows.map((r: any) => r.schema_id))).toEqual(new Set(['1', '2', '3', '4']))
  })

  it('what the chain debited is the fees, the payer deposit and the reward, at the rates of the parameters', async () => {
    const coin = rows.filter((r: any) => r.schema_id !== '2')
    expect(coin.length).toBeGreaterThan(30)
    let checked = 0
    for (const r of coin) {
      const w = await worldAt(Number(r.height) - 1)
      const fees = trustFees(w, r, payees(w, r))
      const dep = scaled(w.params.trust_deposit_rate)
      const vua = r.vua_issuer_accreditation_id ? scaled(w.params.vua_reward_rate) : 0n
      const exact = (fees * (10n ** 18n + dep + vua)) / 10n ** 18n / 10n ** 18n
      expect(exact).toBe(outflow(r))
      checked++
    }
    expect(checked).toBe(coin.length)
  })
})

describe('each settled exchange, checked one block before it ran', () => {
  const ids = Array.from({ length: 46 }, (_, i) => i + 1)

  it.each(ids)('exchange %d is allowed and its debit is what the chain took', async (id) => {
    const r = rows[id - 1]
    const h = Number(r.height) - 1
    const w = await worldAt(h)
    const list = payees(w, r)
    script(w, r, list)
    await fresh(fx)
    const b = await checkOk(fx, request(r), h)

    expect(b.reasons).toEqual([])
    expect(b.unevaluated).toEqual([])
    expect(b.allowed).toBe(true)
    expect(b.transaction_required).toBe(true)
    expect(b.block_height).toBe(String(h))

    const schema = w.schemas.get(r.schema_id)
    expect(b.fees.pricing_asset_type).toBe(schema.pricing_asset_type)
    expect(b.fees.pricing_asset).toBe(schema.pricing_asset)
    expect(b.fees.trust_fees).toMatch(D18)
    expect(scaled(b.fees.trust_fees)).toBe(trustFees(w, r, list))
    expect(b.fees.debit).toEqual([{ denom: 'uvna', amount: outflow(r).toString() }])

    if (r.settlement.sponsor_failure === null) {
      const f = r.settlement.funder_corporation_id
      expect(b.funding_account).toEqual({
        address: r.settlement.funder,
        corporation_id: f,
        kind: f === r.corporation_id ? 'CORPORATION' : 'SPONSOR',
        spendable_balance: [{ denom: 'uvna', amount: '1000000000000' }],
      })
      expect(r.settlement.funder).toBe(policyOf(w, f))
    }

    expect(b.network_fee).toEqual({ denom: 'uvna', amount: '250000' })
    expect(b.fee_payer).toEqual({
      address: w.vs.get(r.payer_vs_id).vs_account,
      kind: 'VS_ACCOUNT',
      spendable_balance: { denom: 'uvna', amount: '1000000000000' },
    })
  })
})

describe('the amounts', () => {
  const eco = async (): Promise<{ w: World; row: any }> => {
    const w = await worldAt(Number(rows[rows.length - 1].height))
    return { w, row: w.ac.get('7') }
  }
  const iss: P = { vs_id: E.issuerVs, msg_type: MSG.ISS, schema_id: E.schema, issuer_accreditation_id: E.issuerAcc }

  const withFees = async (fees: string[], p: P = iss) => {
    const { w, row } = await eco()
    script(
      w,
      rows[0],
      fees.map((f, i) => ({ ...row, id: String(100 + i), issuance_fees: f, verification_fees: f }))
    )
    await fresh(fx)
    return checkOk(fx, p)
  }

  it('Issuance sums the issuance fees of the beneficiaries, not rounded', async () => {
    const b = await withFees(['33333', '1'])
    expect(b.fees.trust_fees).toBe('33334.000000000000000000')
  })

  it('the debit adds the payer deposit, within a unit of rounding', async () => {
    const b = await withFees(['33333'])
    const d = BigInt(b.fees.debit[0].amount)
    expect(d >= 34998n && d <= 35002n).toBe(true)
  })

  it('the Verifiable User Agent reward counts when the entry is not barred', async () => {
    const without = BigInt((await withFees(['33333'])).fees.debit[0].amount)
    const { w, row } = await eco()
    script(w, rows[0], [{ ...row, issuance_fees: '33333' }])
    await fresh(fx)
    const withVua = BigInt((await checkOk(fx, { ...iss, vua_issuer_accreditation_id: '9' })).fees.debit[0].amount)
    expect(withVua - without >= 1665n && withVua - without <= 1669n).toBe(true)
  })

  it('Presentation sums the verification fees', async () => {
    const pres: P = {
      vs_id: E.verifierVs,
      msg_type: MSG.PRES,
      schema_id: E.schema,
      verifier_accreditation_id: E.verifierAcc,
      issuer_accreditation_id: E.issuerAcc,
    }
    const b = await withFees(['500000', '100000'], pres)
    expect(b.fees.trust_fees).toBe('600000.000000000000000000')
    expect(b.fees.debit).toEqual([{ denom: 'uvna', amount: '630000' }])
  })

  it('no beneficiary: no fee, no debit, and funding is the corporation', async () => {
    const b = await withFees([])
    expect(b.fees.trust_fees).toBe('0.000000000000000000')
    expect(b.fees.debit).toEqual([])
    expect(b.funding_account.kind).toBe('CORPORATION')
    expect(b.funding_account.spendable_balance).toEqual([{ denom: 'uvna', amount: '1000000000000' }])
    expect(b.reasons).not.toContain('INSUFFICIENT_FUNDS')
  })

  it('a beneficiary fee of 0 debits nothing', async () => {
    const b = await withFees(['0'])
    expect(b.fees.debit).toEqual([])
    expect(b.transaction_required).toBe(true)
  })

  it('the node is asked for the fees of the references given, at the response block', async () => {
    await withFees(['1'])
    expect(fx.node.requests.length).toBeGreaterThan(0)
    expect(fx.node.requests[0].query.schema_id).toBe(E.schema)
  })
})
