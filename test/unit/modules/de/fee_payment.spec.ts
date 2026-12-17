import { describe, expect, test } from '@jest/globals'
import type { ChainEvent, HandlerCtx } from '../../../../src/core/types'
import { feePaymentJson, txEventHandler, txEventKind } from '../../../../src/modules/de/fee_payment'
import { mergeUnits } from '../../../../src/modules/de/unit'

const ev = (attrs: Record<string, string>): Pick<ChainEvent, 'attrs'> => ({ attrs })

describe('txEventKind', () => {
  test('the three shapes of the SDK tx event', () => {
    expect(txEventKind(ev({ fee: '10uvna', fee_payer: 'verana1x' }))).toBe('FEE')
    expect(txEventKind(ev({ acc_seq: 'verana1x/4' }))).toBe('ACC_SEQ')
    expect(txEventKind(ev({ signature: 'abc==' }))).toBe('SIGNATURE')
  })

  test('another shape is unknown', () => {
    expect(txEventKind(ev({}))).toBeNull()
    expect(txEventKind(ev({ other: '1' }))).toBeNull()
  })

  test('the fee shape wins when an event carries more than one key', () => {
    expect(txEventKind(ev({ fee: '', acc_seq: 'x' }))).toBe('FEE')
  })
})

describe('txEventHandler', () => {
  const ctxOf = (attrs: Record<string, string>) => ({ event: { attrs } }) as unknown as HandlerCtx

  test('only the fee deduction reaches the fee handler', async () => {
    const seen: string[] = []
    const handler = txEventHandler(async (c) => {
      seen.push(c.event.attrs.fee ?? '')
    })
    await handler(ctxOf({ fee: '5uvna' }))
    await handler(ctxOf({ acc_seq: 'a/1' }))
    await handler(ctxOf({ signature: 's' }))
    await handler(ctxOf({}))
    expect(seen).toEqual(['5uvna'])
  })

  test('without a fee handler every shape is a no-op', async () => {
    expect(await txEventHandler(undefined)(ctxOf({ fee: '5uvna' }))).toBeUndefined()
  })
})

describe('feePaymentJson', () => {
  const row = {
    id: '4',
    height: '120',
    time_ns: '1800000000000000005',
    tx_hash: 'abcd',
    fee: [{ denom: 'uvna', amount: '100' }],
    fee_payer: 'verana1payer',
    payer_corporation_id: '2',
    fee_granter: 'verana1granter',
    granter_corporation_id: null,
    sponsor_corporation_id: '7',
    sponsor_paid: true,
    grantee: 'verana1grantee',
    failed: false,
  }

  test('the object of DE-QRY-7', () => {
    expect(feePaymentJson(row)).toEqual({
      id: '4',
      height: '120',
      time: '2027-01-15T08:00:00.000000005Z',
      tx_hash: 'ABCD',
      fee: [{ denom: 'uvna', amount: '100' }],
      fee_payer: 'verana1payer',
      payer_corporation_id: '2',
      fee_granter: 'verana1granter',
      granter_corporation_id: null,
      sponsor_corporation_id: '7',
      sponsor_paid: true,
      grantee: 'verana1grantee',
      failed: false,
    })
  })

  test('an empty fee and no granter render as they are', () => {
    const json = feePaymentJson({
      ...row,
      fee: null,
      fee_granter: '',
      sponsor_corporation_id: null,
      sponsor_paid: false,
    })
    expect(json).toMatchObject({ fee: [], fee_granter: '', sponsor_corporation_id: null, sponsor_paid: false })
  })
})

describe('mergeUnits', () => {
  const h = async () => undefined

  test('handlers, hooks and seeds of every unit are joined', async () => {
    const merged = mergeUnits([
      { handlers: { 'de/a': h }, seed: () => [] },
      { handlers: { 'de/b': h }, msgHooks: { '/x.Msg': () => undefined }, onFee: h },
    ])
    expect(Object.keys(merged.handlers)).toEqual(['de/a', 'de/b'])
    expect(Object.keys(merged.msgHooks)).toEqual(['/x.Msg'])
    expect(merged.onFee).toBe(h)
    expect(await merged.seed?.({}, {} as never)).toEqual([])
  })

  test('a handler or a hook given twice, and a second fee handler, are refused', () => {
    expect(() => mergeUnits([{ handlers: { 'de/a': h } }, { handlers: { 'de/a': h } }])).toThrow(/given twice/)
    expect(() =>
      mergeUnits([
        { handlers: {}, msgHooks: { '/x': () => undefined } },
        { handlers: {}, msgHooks: { '/x': () => undefined } },
      ])
    ).toThrow(/given twice/)
    expect(() =>
      mergeUnits([
        { handlers: {}, onFee: h },
        { handlers: {}, onFee: h },
      ])
    ).toThrow(/more than one fee/)
  })

  test('seed effects run in unit order', async () => {
    const order: number[] = []
    const merged = mergeUnits([
      { handlers: {}, seedEffects: () => void order.push(1) },
      { handlers: {}, seedEffects: async () => void order.push(2) },
    ])
    await merged.seedEffects?.({}, {} as never)
    expect(order).toEqual([1, 2])
  })
})
