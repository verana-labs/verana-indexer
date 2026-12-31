import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import { decodeBlock } from '../../../../src/core/decode/block'
import { createCodecs } from '../../../../src/core/decode/codecs'
import { parseTimeNs } from '../../../../src/core/decode/time'
import { ChainIdMismatch, DecodeError } from '../../../../src/core/fetch/errors'
import { attr, authzExec, bankSend, makeTx, rawBlock, storeDigest, submitProposal } from './builders'

const codecs = createCodecs()

describe('decodeBlock', () => {
  it('reads height, hash, chain id and header time with nanoseconds', () => {
    const b = decodeBlock(rawBlock(5, { time: '2026-01-01T00:00:00.123456789Z' }), 'test-1', codecs)
    expect(b).toMatchObject({
      chainId: 'test-1',
      height: 5,
      hash: 'HASH5',
      txs: [],
      preBlock: [],
      beginBlock: [],
      endBlock: [],
    })
    expect(b.timeNs).toBe(parseTimeNs('2026-01-01T00:00:00Z') + BigInt(123456789))
  })

  it('treats txs_results null as no txs', () => {
    const b = decodeBlock(rawBlock(5, { txResults: null }), 'test-1', codecs)
    expect(b.txs).toEqual([])
  })

  it('throws ChainIdMismatch for a block of another chain', () => {
    expect(() => decodeBlock(rawBlock(5, { chainId: 'other' }), 'test-1', codecs)).toThrow(ChainIdMismatch)
  })

  it('throws when the tx count differs from the tx results', () => {
    expect(() => decodeBlock(rawBlock(5, { txs: [makeTx([bankSend()])], txResults: [] }), 'test-1', codecs)).toThrow(
      DecodeError
    )
  })

  it('throws when block_results is for another height', () => {
    const raw = rawBlock(5)
    ;(raw.block_results as { height: string }).height = '6'
    expect(() => decodeBlock(raw, 'test-1', codecs)).toThrow(DecodeError)
  })

  it('decodes tx hash and messages; fee and payer come from the tx event, the granter and the declared payer from the tx', () => {
    const tx = makeTx([bankSend('9')], {
      amount: [{ denom: 'uvna', amount: '12' }],
      payer: 'payer1',
      granter: 'granter1',
    })
    const feeEvent = { type: 'tx', attributes: [attr('fee', '12uvna'), attr('fee_payer', 'granter1')] }
    const b = decodeBlock(
      rawBlock(7, {
        txs: [tx],
        txResults: [{ code: 0, codespace: '', gas_wanted: '100', gas_used: '60', events: [feeEvent] }],
      }),
      'test-1',
      codecs
    )
    const t = b.txs[0]
    expect(t.hash).toBe(createHash('sha256').update(Buffer.from(tx, 'base64')).digest('hex').toUpperCase())
    expect(t).toMatchObject({
      index: 0,
      code: 0,
      codespace: '',
      gasWanted: '100',
      gasUsed: '60',
      fee: [{ denom: 'uvna', amount: '12' }],
      feePayer: 'granter1',
      declaredFeePayer: 'payer1',
      feeGranter: 'granter1',
    })
    expect(t.messages[0].typeUrl).toBe('/cosmos.bank.v1beta1.MsgSend')
  })

  it('keeps the log of the tx result, empty when there is none', () => {
    const run = (log?: string) =>
      decodeBlock(
        rawBlock(7, {
          txs: [makeTx([bankSend()])],
          txResults: [{ code: 5, codespace: 'sdk', ...(log ? { log } : {}) }],
        }),
        'test-1',
        codecs
      ).txs[0]
    expect(run('insufficient funds').log).toBe('insufficient funds')
    expect(run().log).toBe('')
  })

  it('reads several coins and a zero fee from the tx event', () => {
    const run = (fee: string) =>
      decodeBlock(
        rawBlock(7, {
          txs: [makeTx([bankSend()])],
          txResults: [{ code: 0, events: [{ type: 'tx', attributes: [attr('fee', fee), attr('fee_payer', 's1')] }] }],
        }),
        'test-1',
        codecs
      ).txs[0]
    expect(run('3uvna,5ibc/AB12').fee).toEqual([
      { denom: 'uvna', amount: '3' },
      { denom: 'ibc/AB12', amount: '5' },
    ])
    expect(run('').fee).toEqual([])
    expect(run('').feePayer).toBe('s1')
  })

  it('a tx with no tx event has an empty fee and a null payer; the declared payer stays', () => {
    const b = decodeBlock(
      rawBlock(7, {
        txs: [makeTx([bankSend()], { amount: [{ denom: 'uvna', amount: '12' }], payer: 'payer1' })],
        txResults: [{ code: 5, events: [] }],
      }),
      'test-1',
      codecs
    )
    expect(b.txs[0]).toMatchObject({ fee: [], feePayer: null, declaredFeePayer: 'payer1' })
  })

  it('an unset declared payer without a granter is the payer the tx event names', () => {
    const b = decodeBlock(
      rawBlock(7, {
        txs: [makeTx([bankSend()])],
        txResults: [
          { code: 0, events: [{ type: 'tx', attributes: [attr('fee', '1uvna'), attr('fee_payer', 'signer1')] }] },
        ],
      }),
      'test-1',
      codecs
    )
    expect(b.txs[0]).toMatchObject({ feePayer: 'signer1', declaredFeePayer: 'signer1' })
  })

  it('keeps code and codespace of a failed tx and still decodes its messages', () => {
    const b = decodeBlock(
      rawBlock(7, {
        txs: [makeTx([storeDigest()])],
        txResults: [{ code: 1121, codespace: 'de', gas_wanted: '5', gas_used: '4', events: [] }],
      }),
      'test-1',
      codecs
    )
    expect(b.txs[0]).toMatchObject({ code: 1121, codespace: 'de' })
    expect(b.txs[0].messages[0].value).not.toBeNull()
  })

  it('decodes authz and group inner messages', () => {
    const b = decodeBlock(
      rawBlock(7, { txs: [makeTx([authzExec([bankSend()]), submitProposal([storeDigest()])])] }),
      'test-1',
      codecs
    )
    expect(b.txs[0].messages[0].inner?.[0].typeUrl).toBe('/cosmos.bank.v1beta1.MsgSend')
    expect(b.txs[0].messages[1].inner?.[0].typeUrl).toBe('/verana.di.v1.MsgStoreDigest')
  })

  it('keeps an unknown message with null value', () => {
    const tx = makeTx([{ typeUrl: '/ibc.core.client.v1.MsgCreateClient', value: new Uint8Array([1]) }])
    const b = decodeBlock(rawBlock(7, { txs: [tx] }), 'test-1', codecs)
    expect(b.txs[0].messages[0]).toEqual({ typeUrl: '/ibc.core.client.v1.MsgCreateClient', value: null, inner: null })
  })

  it('throws DecodeError for tx bytes that are not a tx', () => {
    expect(() =>
      decodeBlock(rawBlock(7, { txs: [Buffer.from([0xff, 0xff, 0xff]).toString('base64')] }), 'test-1', codecs)
    ).toThrow(DecodeError)
  })

  it('a failed tx whose bytes the node could not decode is a failed tx with no messages, not a halt', () => {
    const garbage = Buffer.from([0xff, 0xff, 0xff]).toString('base64')
    const ante = { type: 'tx', attributes: [attr('fee', '5uvna'), attr('fee_payer', 'verana1p')] }
    const b = decodeBlock(
      rawBlock(7, { txs: [garbage], txResults: [{ code: 2, codespace: 'sdk', events: [ante] }] }),
      'test-1',
      codecs
    )
    expect(b.txs[0]).toMatchObject({
      code: 2,
      codespace: 'sdk',
      messages: [],
      declaredFeePayer: 'verana1p',
      feeGranter: '',
    })
    expect(b.txs[0].hash).toMatch(/^[0-9A-F]{64}$/)
    expect(b.txs[0].fee).toEqual([{ denom: 'uvna', amount: '5' }])
  })

  it('a failed tx with a known message type and broken bytes keeps its failure code and ante events', () => {
    const broken = makeTx([{ typeUrl: '/verana.di.v1.MsgStoreDigest', value: new Uint8Array([0x0a, 0xff]) }])
    const b = decodeBlock(rawBlock(7, { txs: [broken], txResults: [{ code: 4, events: [] }] }), 'test-1', codecs)
    expect(b.txs[0]).toMatchObject({ code: 4, messages: [] })
  })

  it('a tx with code 0 whose bytes cannot be decoded still stops the block', () => {
    const broken = makeTx([{ typeUrl: '/verana.di.v1.MsgStoreDigest', value: new Uint8Array([0x0a, 0xff]) }])
    expect(() => decodeBlock(rawBlock(7, { txs: [broken] }), 'test-1', codecs)).toThrow(DecodeError)
  })

  it('numbers tx events by emission order and reads msg_index and module', () => {
    const events = [
      { type: 'tx', attributes: [attr('fee', '1uvna')] },
      { type: 'message', attributes: [attr('action', 'x'), attr('module', 'bank'), attr('msg_index', '0')] },
      { type: 'transfer', attributes: [attr('amount', '1uvna'), attr('msg_index', '12')] },
      { type: 'weird', attributes: [attr('msg_index', 'abc')] },
    ]
    const b = decodeBlock(
      rawBlock(7, { txs: [makeTx([bankSend()])], txResults: [{ code: 0, events }] }),
      'test-1',
      codecs
    )
    expect(b.txs[0].events.map((e) => [e.type, e.seq, e.msgIndex, e.module, e.mode])).toEqual([
      ['tx', 0, null, null, null],
      ['message', 1, 0, 'bank', null],
      ['transfer', 2, 12, null, null],
      ['weird', 3, null, null, null],
    ])
    expect(b.txs[0].events[1].attrs).toMatchObject({ action: 'x', module: 'bank', msg_index: '0' })
  })

  it('buckets finalize events by mode with seq per bucket', () => {
    const ev = (type: string, mode?: string) => ({
      type,
      attributes: mode ? [attr('x', '1'), attr('mode', mode)] : [attr('x', '1')],
    })
    const b = decodeBlock(
      rawBlock(7, {
        finalize: [
          ev('a', 'EndBlock'),
          ev('b', 'BeginBlock'),
          ev('c'),
          ev('d', 'EndBlock'),
          ev('e', 'BeginBlock'),
          ev('f', 'PreBlock'),
        ],
      }),
      'test-1',
      codecs
    )
    expect(b.endBlock.map((e) => [e.type, e.seq, e.mode])).toEqual([
      ['a', 0, 'EndBlock'],
      ['d', 1, 'EndBlock'],
    ])
    expect(b.beginBlock.map((e) => [e.type, e.seq, e.mode])).toEqual([
      ['b', 0, 'BeginBlock'],
      ['e', 1, 'BeginBlock'],
    ])
    expect(b.preBlock.map((e) => [e.type, e.seq, e.mode])).toEqual([
      ['c', 0, 'PreBlock'],
      ['f', 1, 'PreBlock'],
    ])
  })

  it('reads the marker of the SDK, the last mode, over a mode of the event itself', () => {
    const own = (value: string) => ({ type: 'a', attributes: [attr('mode', value), attr('mode', 'EndBlock')] })
    const b = decodeBlock(rawBlock(7, { finalize: [own('FAST'), own('BeginBlock')] }), 'test-1', codecs)
    expect(b.endBlock.map((e) => [e.seq, e.mode, e.attrs.mode])).toEqual([
      [0, 'EndBlock', 'EndBlock'],
      [1, 'EndBlock', 'EndBlock'],
    ])
    expect(b.beginBlock).toEqual([])
  })

  it('throws on an unknown event mode', () => {
    expect(() =>
      decodeBlock(rawBlock(7, { finalize: [{ type: 'a', attributes: [attr('mode', 'Other')] }] }), 'test-1', codecs)
    ).toThrow(DecodeError)
  })

  it('reads attributes as plain strings and tolerates missing attributes', () => {
    const b = decodeBlock(
      rawBlock(7, {
        finalize: [
          { type: 'a', attributes: null },
          { type: 'b', attributes: [{ key: 'k' }, attr('mode', 'EndBlock')] },
        ],
      }),
      'test-1',
      codecs
    )
    expect(b.preBlock[0].attrs).toEqual({})
    expect(b.endBlock[0].attrs).toEqual({ k: '', mode: 'EndBlock' })
  })
})
