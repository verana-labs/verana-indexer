import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { ACCREDITATION } from '../../../src/modules/ac/entities'
import { acExpiry } from '../../../src/modules/ac/expiry'
import { blockCtx, openTestDb, type TestDb } from '../core/harness'

let t: TestDb

const SEC = BigInt(1_000_000_000)
const NOW = BigInt(1_800_000_000) * SEC
const DUE = 10_000
const LATER = 500
const PENDING = 500

const insert = (from: number, to: number, until: string, state: string): Promise<unknown> =>
  t.db.raw(
    `INSERT INTO accreditation_v (entry_id, valid_from, id, schema_id, role, vs_id, created, validation_fees, issuance_fees,
        verification_fees, effective_until, onboarding_state, onboarding_last_state_change, onboarding_fees, onboarding_deposit,
        onboarding_funding_account, onboarding_summary_digest, issuance_fee_discount, verification_fee_discount, modified)
     SELECT n, 1, n, 1, 'ISSUER', 1, 1, 0, 0, 0, ${until}, ?, 1, 0, 0, '', '', 0, 0, 1 FROM generate_series(?::int, ?::int) n`,
    [state, from, to]
  )

beforeAll(async () => {
  t = await openTestDb({}, [ACCREDITATION])
  // many entries share an end, so the order is by id inside a second
  await insert(1, DUE, `${NOW / SEC - BigInt(600)}::bigint * 1000000000 + (n % 300)::bigint * 1000000000`, 'VALIDATED')
  await insert(DUE + 1, DUE + LATER, `${NOW / SEC + BigInt(10)}::bigint * 1000000000`, 'VALIDATED')
  await insert(DUE + LATER + 1, DUE + LATER + PENDING, `${NOW / SEC - BigInt(5)}::bigint * 1000000000`, 'PENDING')
}, 120000)

afterAll(async () => {
  await t?.close()
})

describe('the expiry tick', () => {
  test('10,000 due entries end in pages of 1,000, oldest end first then by id, and nothing else ends', async () => {
    const written: number[] = []
    const selects: string[] = []
    await t.db.transaction(async (trx) => {
      trx.on('query', (q: { sql: string }) => {
        if (/^select "entry_id", "effective_until" from "accreditation_v" .* limit /i.test(q.sql)) selects.push(q.sql)
      })
      const ctx = blockCtx(t, trx, 50, NOW)
      const store = Object.create(t.store)
      store.write = (...args: Parameters<typeof t.store.write>) => {
        written.push(args[2])
        return t.store.write(...args)
      }
      await acExpiry.run({ ...ctx, store }, 50, NOW, NOW - SEC)
    })
    const due = Array.from({ length: DUE }, (_, i) => i + 1)
    const expected = [...due].sort((a, b) => (a % 300) - (b % 300) || a - b)
    expect(written).toEqual(expected)
    expect(selects.length).toBe(DUE / 1000 + 1)
    const ended = await t.db('accreditation_v').whereNull('valid_to').where('deleted', true).count('* as n').first()
    expect(Number(ended?.n)).toBe(DUE)
    const rows = await t.db('accreditation_v').whereNull('valid_to').where('entry_id', '<=', DUE).select('*')
    for (const r of rows) {
      expect(r.deleted_height).toBe('50')
      expect(r.end_reason).toBe('EXPIRED')
      expect(r.deleted_at).toBe(r.effective_until)
    }
    expect(
      await t.db('accreditation_v').whereNull('valid_to').where('entry_id', '>', DUE).where('deleted', true).first()
    ).toBeUndefined()
  }, 180000)
})
