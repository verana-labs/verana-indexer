import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import { describe, expect, test } from '@jest/globals'
import { MsgSend } from 'cosmjs-types/cosmos/bank/v1beta1/tx'
import { AuthInfo, TxBody, TxRaw } from 'cosmjs-types/cosmos/tx/v1beta1/tx'
import { table } from './_fixtures'
import { under } from './_stubs'

const sha256Upper = (bytes: Uint8Array): string => createHash('sha256').update(bytes).digest('hex').toUpperCase()
const secs = (rfc: string): bigint => BigInt(Date.parse(rfc)) / 1000n

describe('txHash (L106-107)', () => {
  test('L106 the hash of the bytes is the upper-case hex SHA-256', () => {
    table<string, string>(
      [
        ['abc', 'BA7816BF8F01CFEA414140DE5DAE2223B00361A396177A9CB410FF61F20015AD'],
        ['hello', '2CF24DBA5FB0A30E26E83B2AC5B9E29E1B161E5C1FA7425E73043362938B9824'],
        ['', 'E3B0C44298FC1C149AFBF4C8996FB92427AE41E4649B934CA495991B7852B855'],
      ],
      (text) => under.txHash(Buffer.from(text).toString('base64'))
    )
  })

  test('L106 a base64 value with padding is decoded before hashing', () => {
    expect(under.txHash('YQ==')).toBe('CA978112CA1BBDCAFAC231B39A23DC4DA786EFF8147C4E72B9807785AFEE48BB')
  })

  test('L106 the hash is 64 upper-case hexadecimal characters for arbitrary bytes', () => {
    const bytes = Uint8Array.from({ length: 300 }, (_v, i) => (i * 7) % 256)
    const hash = under.txHash(Buffer.from(bytes).toString('base64'))

    expect(hash).toMatch(/^[0-9A-F]{64}$/)
    expect(hash).toBe(sha256Upper(bytes))
  })
})

describe('parseTimeNs (L41-51)', () => {
  test('L47 whole seconds', () => {
    expect(under.parseTimeNs('2023-11-14T22:13:20Z')).toBe(1_700_000_000_000_000_000n)
  })

  test('L48 the sub-second part keeps every digit, short fractions are padded', () => {
    const base = 1_700_000_000_000_000_000n
    table<string, bigint>(
      [
        ['.5', base + 500_000_000n],
        ['.123', base + 123_000_000n],
        ['.9070348', base + 907_034_800n],
        ['.000120', base + 120_000n],
        ['.123456789', base + 123_456_789n],
        ['.000000001', base + 1n],
      ],
      (fraction) => under.parseTimeNs(`2023-11-14T22:13:20${fraction}Z`)
    )
  })

  test('L48 nanosecond precision survives beyond the range of a double', () => {
    const a = under.parseTimeNs('2026-12-15T19:30:36.907034801Z')
    const b = under.parseTimeNs('2026-12-15T19:30:36.907034800Z')

    expect(a - b).toBe(1n)
    expect(a).toBe(secs('2026-12-15T19:30:36Z') * 1_000_000_000n + 907_034_801n)
  })

  test('L47 a year-9999 time is exact', () => {
    expect(under.parseTimeNs('9999-12-31T23:59:59Z')).toBe(253_402_300_799n * 1_000_000_000n)
  })

  test('L47 the epoch is zero', () => {
    expect(under.parseTimeNs('1970-01-01T00:00:00Z')).toBe(0n)
  })
})

describe('decodeBlock (L106, L1176-1199)', () => {
  const attrs = (o: Record<string, string>) => Object.entries(o).map(([key, value]) => ({ key, value, index: true }))

  function tx(): { b64: string; raw: Uint8Array } {
    const body = TxBody.encode(
      TxBody.fromPartial({
        messages: [
          {
            typeUrl: '/cosmos.bank.v1beta1.MsgSend',
            value: MsgSend.encode(
              MsgSend.fromPartial({
                fromAddress: 'verana1from',
                toAddress: 'verana1to',
                amount: [{ denom: 'uvna', amount: '5' }],
              })
            ).finish(),
          },
        ],
      })
    ).finish()
    const authInfo = AuthInfo.encode(
      AuthInfo.fromPartial({ fee: { amount: [{ denom: 'uvna', amount: '9' }], gasLimit: 200000n, payer: '' } })
    ).finish()
    const raw = TxRaw.encode(
      TxRaw.fromPartial({ bodyBytes: body, authInfoBytes: authInfo, signatures: [new Uint8Array(64)] })
    ).finish()
    return { b64: Buffer.from(raw).toString('base64'), raw }
  }

  function raw(overrides: { chainId?: string; finalize?: unknown; txs?: string[]; txsResults?: unknown[] } = {}) {
    const t = tx()
    const txs = overrides.txs ?? [t.b64]
    return {
      height: 42,
      block: {
        block_id: { hash: 'ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789' },
        block: {
          header: { chain_id: overrides.chainId ?? 'vna-test-1', height: '42', time: '2026-12-15T19:30:36.9070348Z' },
          data: { txs },
        },
      },
      block_results: {
        height: '42',
        txs_results: overrides.txsResults ?? [
          {
            code: 0,
            codespace: '',
            gas_wanted: '155288',
            gas_used: '91715',
            events: [
              { type: 'tx', attributes: attrs({ fee: '9uvna', fee_payer: 'verana1from' }) },
              { type: 'message', attributes: attrs({ action: '/cosmos.bank.v1beta1.MsgSend', msg_index: '0' }) },
              { type: 'transfer', attributes: attrs({ recipient: 'verana1to', amount: '5uvna', msg_index: '0' }) },
              { type: 'update_module_parameters', attributes: attrs({ module: 'xr', msg_index: '0' }) },
            ],
          },
        ],
        finalize_block_events: overrides.finalize ?? null,
      },
    }
  }

  const decode = (r: ReturnType<typeof raw>) => under.decodeBlock(r, 'vna-test-1', under.createCodecs())

  test('L47 the block time is the header time with its sub-second part', () => {
    const b = decode(raw())

    expect(b.timeNs).toBe(secs('2026-12-15T19:30:36Z') * 1_000_000_000n + 907_034_800n)
    expect(b.height).toBe(42)
    expect(b.chainId).toBe('vna-test-1')
    expect(b.hash).toBe('ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789')
  })

  test('L106 the transaction hash is the upper-case hex SHA-256 of the tx bytes', () => {
    const b = decode(raw())

    expect(b.txs[0].hash).toBe(sha256Upper(tx().raw))
    expect(b.txs[0].index).toBe(0)
  })

  test('L1199 the transaction body is decoded into messages', () => {
    const [m] = decode(raw()).txs[0].messages

    expect(m.typeUrl).toBe('/cosmos.bank.v1beta1.MsgSend')
    expect(m.inner).toBeNull()
  })

  test('L3791 the result of a transaction: code, codespace, gas as decimal strings', () => {
    const t = decode(raw()).txs[0]

    expect([t.code, t.codespace, t.gasWanted, t.gasUsed]).toEqual([0, '', '155288', '91715'])
  })

  test('L3791 a failed transaction keeps its code and codespace', () => {
    const r = raw({
      txsResults: [
        {
          code: 5,
          codespace: 'sdk',
          gas_wanted: '10',
          gas_used: '9',
          events: [{ type: 'tx', attributes: attrs({ fee: '9uvna' }) }],
        },
      ],
    })
    const t = decode(r).txs[0]

    expect([t.code, t.codespace]).toEqual([5, 'sdk'])
    expect(t.events.map((e) => e.type)).toEqual(['tx'])
  })

  test('L954 events carry their msg_index as a number, null when the event has none', () => {
    const events = decode(raw()).txs[0].events

    expect(events.map((e) => [e.type, e.msgIndex])).toEqual([
      ['tx', null],
      ['message', 0],
      ['transfer', 0],
      ['update_module_parameters', 0],
    ])
  })

  test('L1176 events keep their emission order with increasing seq', () => {
    const seqs = decode(raw()).txs[0].events.map((e) => e.seq)

    expect([...seqs].sort((a, b) => a - b)).toEqual(seqs)
    expect(new Set(seqs).size).toBe(seqs.length)
  })

  test('L1176 the module attribute becomes the event module, other attributes stay as attributes', () => {
    const events = decode(raw()).txs[0].events

    expect(events[3].module).toBe('xr')
    expect(events[2].module).toBeNull()
    expect(events[2].attrs.recipient).toBe('verana1to')
    expect(events[2].attrs.amount).toBe('5uvna')
  })

  test('L1191 (ruling) finalize-block events go to the bucket of their mode, none in a transaction', () => {
    const finalize = [
      { type: 'pre_x', attributes: attrs({}) },
      { type: 'begin_x', attributes: attrs({ mode: 'BeginBlock' }) },
      { type: 'end_a', attributes: attrs({ mode: 'EndBlock', module: 'td' }) },
      { type: 'end_b', attributes: attrs({ mode: 'EndBlock' }) },
    ]
    const b = decode(raw({ finalize }))

    expect(b.preBlock.map((e) => e.type)).toEqual(['pre_x'])
    expect(b.beginBlock.map((e) => e.type)).toEqual(['begin_x'])
    expect(b.endBlock.map((e) => e.type)).toEqual(['end_a', 'end_b'])
    expect(b.endBlock[0].module).toBe('td')
    expect(b.endBlock.every((e) => e.mode === 'EndBlock' && e.msgIndex === null)).toBe(true)
    expect(b.txs[0].events.some((e) => e.type.startsWith('end_'))).toBe(false)
  })

  test('L1191 a block without finalize-block events has empty buckets', () => {
    const b = decode(raw({ finalize: null }))

    expect([b.preBlock, b.beginBlock, b.endBlock]).toEqual([[], [], []])
  })

  test('L1191 a block without transactions has no transaction', () => {
    expect(decode(raw({ txs: [], txsResults: [] })).txs).toEqual([])
  })

  test('L1197 (ruling) a header of another chain id fails the decode', () => {
    let error: Error | undefined
    try {
      decode(raw({ chainId: 'other-chain' }))
    } catch (e) {
      error = e as Error
    }

    expect(error).toBeDefined()
    expect(error?.message).not.toMatch(/not landed or renamed/)
  })
})
