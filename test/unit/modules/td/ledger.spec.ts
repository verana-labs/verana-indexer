import { describe, expect, test } from '@jest/globals'
import type { ApiError } from '../../../../src/api/framework/errors'
import { parseQuery } from '../../../../src/api/framework/params'
import { parseRequest, type Route } from '../../../../src/api/framework/route'
import { loadRegistry } from '../../../../src/core/registry'
import { addDecimal, decimalOf, scaledOf, subDecimal } from '../../../../src/modules/td/decimal'
import { seedParticipationDeposits } from '../../../../src/modules/td/ledger'
import routes from '../../../../src/modules/td/routes'

const route = (path: string): Route => {
  const found = (routes as Route[]).find((r) => r.path === path)
  if (!found) throw new Error(`no route ${path}`)
  return found
}

const failure = (r: Route, query: string): { status: number; detail: string } | null => {
  try {
    parseRequest(r, parseQuery(query), null)
    return null
  } catch (e) {
    return { status: (e as ApiError).status, detail: (e as ApiError).detail }
  }
}

describe('decimals of the ledger', () => {
  test('a decimal is its integer of 10^-18 units and back, with 18 fractional digits', () => {
    expect(scaledOf('0')).toBe(0n)
    expect(scaledOf('1.5')).toBe(1500000000000000000n)
    expect(scaledOf('0.000000000000000001')).toBe(1n)
    expect(scaledOf('-0.25')).toBe(-250000000000000000n)
    expect(scaledOf(null)).toBe(0n)
    expect(decimalOf(0n)).toBe('0.000000000000000000')
    expect(decimalOf(1n)).toBe('0.000000000000000001')
    expect(decimalOf(1500000000000000000n)).toBe('1.500000000000000000')
    expect(decimalOf(-250000000000000000n)).toBe('-0.250000000000000000')
  })

  test('sums and differences are exact, with no rounding', () => {
    expect(addDecimal('0.1', '0.2')).toBe('0.300000000000000000')
    expect(addDecimal('0.000000500000000000', '0.000000000000000001')).toBe('0.000000500000000001')
    expect(subDecimal('1', '0.999999999999999999')).toBe('0.000000000000000001')
    expect(addDecimal('123456789012345678901234567890.5', '0.5')).toBe(
      '123456789012345678901234567891.000000000000000000'
    )
    expect(subDecimal('0.25', '0.25')).toBe('0.000000000000000000')
  })

  test('a value with more than 18 fractional digits is refused', () => {
    expect(() => scaledOf('0.0000000000000000001')).toThrow()
  })
})

describe('P11 the exported deposits as seed records', () => {
  const exported = {
    td: {
      participation_trust_deposits: [
        {
          vs_id: '7',
          schema_id: '3',
          role: 'ISSUER',
          tu: '0.5',
          fiat_cost: '50',
          unrepaid_slash: '0',
          unrepaid_fiat: '0',
          slash_count: 2,
          excluded: true,
          accreditation_ids: ['4', '9'],
        },
        { vs_id: '8', schema_id: '3', role: 5, tu: '0', fiat_cost: '0', unrepaid_slash: '0', unrepaid_fiat: '0' },
      ],
    },
  }

  test('one record per deposit, keyed by vs_id, schema_id and role name, in export order', () => {
    const records = seedParticipationDeposits(exported)
    expect(records.map((r) => [r.entityType, r.key])).toEqual([
      ['PARTICIPATION_TRUST_DEPOSIT', '7/3/ISSUER'],
      ['PARTICIPATION_TRUST_DEPOSIT', '8/3/ECOSYSTEM'],
    ])
  })

  test('the whole stored state, with the ids as integers and the absent parts as their zero', () => {
    const [first, second] = seedParticipationDeposits(exported)
    expect(first.fields).toEqual({
      vs_id: 7,
      schema_id: 3,
      role: 'ISSUER',
      tu: '0.5',
      fiat_cost: '50',
      unrepaid_slash: '0',
      unrepaid_fiat: '0',
      slash_count: 2,
      excluded: true,
      accreditation_ids: [4n, 9n],
    })
    expect(second.fields).toMatchObject({ role: 'ECOSYSTEM', slash_count: 0, excluded: false, accreditation_ids: [] })
  })

  test('an export with no deposits seeds none, and an unknown role is refused', () => {
    expect(seedParticipationDeposits({})).toEqual([])
    expect(seedParticipationDeposits({ td: {} })).toEqual([])
    expect(() => seedParticipationDeposits({ td: { participation_trust_deposits: [{ role: 'NOBODY' }] } })).toThrow(
      /unknown role/
    )
  })
})

describe('the registered modules', () => {
  test('the ledger events are handled and no longer skipped', async () => {
    const registry = await loadRegistry()
    for (const key of [
      'td/mint_trust_units',
      'td/repay_slash',
      'ac/set_participation_exclusion',
      'ac/slash_participation_trust_deposit',
    ]) {
      expect(registry.handlers.has(key)).toBe(true)
      expect(registry.skips.has(key)).toBe(false)
    }
  })
})

describe('TD-QRY-4 to TD-QRY-6 parameters', () => {
  const get = route('/v5/trust-deposit/participation')
  const list = route('/v5/trust-deposit/participations')
  const history = route('/v5/trust-deposit/participation-history')

  test('the key is required and its role is an AccreditationRole name', () => {
    for (const r of [get, history]) {
      expect(failure(r, 'vs_id=1&schema_id=2&role=ISSUER')).toBeNull()
      expect(failure(r, 'schema_id=2&role=ISSUER')?.status).toBe(400)
      expect(failure(r, 'vs_id=1&role=ISSUER')?.status).toBe(400)
      expect(failure(r, 'vs_id=1&schema_id=2')?.status).toBe(400)
      expect(failure(r, 'vs_id=1&schema_id=2&role=1')?.status).toBe(400)
      expect(failure(r, 'vs_id=1&schema_id=2&role=issuer')?.status).toBe(400)
      expect(failure(r, 'vs_id=0&schema_id=2&role=ISSUER')?.status).toBe(400)
      expect(failure(r, 'vs_id=x&schema_id=2&role=ISSUER')?.status).toBe(400)
    }
  })

  test('the action, ledger and trust parameters of later versions answer 400 with the standard text', () => {
    expect(failure(get, 'vs_id=1&schema_id=2&role=ISSUER&for_corporation_id=3')).toEqual({
      status: 400,
      detail: 'parameter for_corporation_id is not available in this version',
    })
    // TD-QRY-4 lists no trust parameter and TD-QRY-6 no parameter beyond the key
    for (const name of ['trust_data', 'trust_sections', 'trust_service_types']) {
      expect(failure(get, `vs_id=1&schema_id=2&role=ISSUER&${name}=3`)?.detail).toBe(`unknown parameter "${name}"`)
    }
    for (const name of ['for_corporation_id', 'trust_data', 'trust_sections', 'trust_service_types']) {
      expect(failure(history, `vs_id=1&schema_id=2&role=ISSUER&${name}=3`)?.detail).toBe(`unknown parameter "${name}"`)
    }
    for (const name of [
      'barred',
      'excluded',
      'min_tu',
      'max_tu',
      'trust_data',
      'trust_sections',
      'trust_service_types',
      'for_corporation_id',
    ]) {
      expect(failure(list, `${name}=x`)).toEqual({
        status: 400,
        detail: `parameter ${name} is not available in this version`,
      })
    }
  })

  test('the filters are typed, and a repeated or unknown parameter is refused', () => {
    expect(
      failure(
        list,
        'corporation_id=1&vs_id=2&vid=did:web:x&schema_id=3&ecosystem_id=4&role=HOLDER&has_accreditations=true&include_deleted=false'
      )
    ).toBeNull()
    for (const bad of [
      'corporation_id=x',
      'vs_id=-1',
      'schema_id=0',
      'ecosystem_id=1.5',
      'role=7',
      'has_accreditations=yes',
      'include_deleted=1',
      'limit=0',
      'limit=1025',
      'sort=vs_id',
      'nope=1',
    ])
      expect([bad, failure(list, bad)?.status]).toEqual([bad, 400])
  })

  test('the pages are by id: sort id or -id, min_id and max_id, and 64 rows by default', () => {
    const parsed = parseRequest(list, parseQuery('sort=id&min_id=3&max_id=9&limit=5'), null)
    expect(parsed.page).toMatchObject({ kind: 'id', limit: 5, descending: false })
    expect(parseRequest(list, parseQuery(''), null).page).toMatchObject({ kind: 'id', limit: 64, descending: true })
    expect(parseRequest(history, parseQuery('vs_id=1&schema_id=2&role=ISSUER'), null).page).toMatchObject({
      kind: 'id',
      descending: true,
    })
  })
})
