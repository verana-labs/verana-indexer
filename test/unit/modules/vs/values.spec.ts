import { describe, expect, test } from '@jest/globals'
import {
  configFields,
  configOfExport,
  configOfMessage,
  EMPTY_CONFIG,
  periodSeconds,
} from '../../../../src/modules/vs/values'
import { seenAt, type VidHistoryRow, viewOfRow } from '../../../../src/modules/vs/vid_history'

const SEC = BigInt(1_000_000_000)
const msg = (value: Record<string, unknown>) => ({ typeUrl: '/x', value, inner: null })

describe('period', () => {
  test('whole seconds; zero and absent are none', () => {
    expect(periodSeconds('3600s')).toBe(BigInt(3600))
    expect(periodSeconds('20.000s')).toBe(BigInt(20))
    expect(periodSeconds('0s')).toBeNull()
    expect(periodSeconds(null)).toBeNull()
    expect(periodSeconds('')).toBeNull()
  })

  test('a fraction or another unit is refused', () => {
    expect(() => periodSeconds('1.5s')).toThrow(RangeError)
    expect(() => periodSeconds('2m')).toThrow(RangeError)
  })
})

describe('configuration of a message', () => {
  test('empty message types leave the entry with no configuration, whatever else the message holds', () => {
    expect(
      configOfMessage(
        msg({ vsAccountMsgTypes: [], vsAccountPeriod: '60s', vsAccountFeeSpendLimit: [{ denom: 'uvna', amount: '1' }] })
      )
    ).toEqual(EMPTY_CONFIG)
    expect(configOfMessage(null)).toEqual(EMPTY_CONFIG)
  })

  test('message types, period and a spend limit sorted by denom; snake case names are read too', () => {
    const config = configOfMessage(
      msg({
        vs_account_msg_types: ['MSG_TYPE_STORE_DIGEST'],
        vs_account_period: '60s',
        vs_account_spend_limit: [
          { denom: 'uvna', amount: '9' },
          { denom: 'ubar', amount: '8' },
        ],
        vs_account_fee_spend_limit: [
          { denom: 'uvna', amount: '2' },
          { denom: 'ufoo', amount: '1' },
        ],
      })
    )
    expect(config).toEqual({
      msg_types: ['MSG_TYPE_STORE_DIGEST'],
      period: BigInt(60),
      spend_limit: [
        { denom: 'ubar', amount: '8' },
        { denom: 'uvna', amount: '9' },
      ],
      fee_spend_limit: [
        { denom: 'ufoo', amount: '1' },
        { denom: 'uvna', amount: '2' },
      ],
    })
    expect(Object.keys(configFields(config))).toEqual(['msg_types', 'spend_limit', 'fee_spend_limit', 'period'])
  })

  test('an exported entry carries its configuration as stored', () => {
    expect(configOfExport({ msg_types: ['MSG_TYPE_STORE_DIGEST'], period: '3600s', fee_spend_limit: [] })).toEqual({
      msg_types: ['MSG_TYPE_STORE_DIGEST'],
      period: BigInt(3600),
      spend_limit: [],
      fee_spend_limit: [],
    })
    expect(
      configOfExport({ msg_types: [], period: null, fee_spend_limit: [] }, [{ denom: 'uvna', amount: '5' }])
    ).toMatchObject({ spend_limit: [{ denom: 'uvna', amount: '5' }] })
    expect(configOfExport({ msg_types: [], period: null, fee_spend_limit: [] })).toEqual(EMPTY_CONFIG)
  })
})

describe('how a row stands at a response block', () => {
  const row: VidHistoryRow = {
    id: 1,
    vsId: 7,
    vid: 'did:a',
    acquiredAt: BigInt(10) * SEC,
    acquiredHeight: 10,
    replacedAt: BigInt(20) * SEC,
    replacedHeight: 20,
    transitionUntil: BigInt(80) * SEC,
  }
  const open: VidHistoryRow = { ...row, replacedAt: null, replacedHeight: null, transitionUntil: null }

  test('an open row is current and has no window', () => {
    expect(viewOfRow(open, 50, BigInt(50) * SEC)).toMatchObject({ current: true, replaced: false, windowOpen: false })
  })

  test('heights decide whether the row is replaced, times decide the window', () => {
    expect(viewOfRow(row, 19, BigInt(19) * SEC)).toMatchObject({ current: true, windowOpen: false })
    expect(viewOfRow(row, 20, BigInt(20) * SEC)).toMatchObject({ current: false, windowOpen: true })
    expect(viewOfRow(row, 40, BigInt(79) * SEC)).toMatchObject({ windowOpen: true })
    // the end of the window is outside it
    expect(viewOfRow(row, 40, BigInt(80) * SEC)).toMatchObject({ current: false, windowOpen: false })
    // a block time that is not after the rotation's time still follows the height
    expect(viewOfRow(row, 21, BigInt(5) * SEC)).toMatchObject({ current: false, windowOpen: true })
  })

  test('a window that ends with the rotation is never open', () => {
    const none = { ...row, transitionUntil: row.replacedAt }
    expect(viewOfRow(none, 20, BigInt(20) * SEC).windowOpen).toBe(false)
  })

  test('a rotation above the block has not happened: the row is shown unreplaced', () => {
    expect(seenAt(row, 19)).toEqual(open)
    expect(seenAt(row, 20)).toBe(row)
    expect(seenAt(open, 5)).toBe(open)
  })
})
