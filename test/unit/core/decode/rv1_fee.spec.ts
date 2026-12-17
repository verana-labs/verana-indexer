import { decodeBlock } from '../../../../src/core/decode/block'
import { createCodecs } from '../../../../src/core/decode/codecs'
import { attr, bankSend, makeTx, rawBlock } from './builders'

const codecs = createCodecs()
const feeEvent = (fee: string, payer: string) => ({
  type: 'tx',
  attributes: [attr('fee', fee), attr('fee_payer', payer)],
})

// RV1-M1: IDX-DE-QRY-7 reads fee and fee_payer from the `tx` event; the declared payer is the grantee
describe('RV1 fee payment hook (L3775-3791)', () => {
  it('fee_payer is the payer of the tx event when the tx declares a payer and a granter', () => {
    const tx = makeTx([bankSend()], {
      amount: [{ denom: 'uvna', amount: '10' }],
      payer: 'verana1declared',
      granter: 'verana1granter',
    })
    const b = decodeBlock(
      rawBlock(7, { txs: [tx], txResults: [{ code: 0, events: [feeEvent('10uvna', 'verana1sponsor')] }] }),
      'test-1',
      codecs
    )
    expect(b.txs[0].feePayer).toBe('verana1sponsor')
  })

  it('a tx its ante handler rejected (no tx event) keeps no fee', () => {
    const tx = makeTx([bankSend()], { amount: [{ denom: 'uvna', amount: '10' }], payer: 'verana1declared' })
    const b = decodeBlock(rawBlock(7, { txs: [tx], txResults: [{ code: 5, events: [] }] }), 'test-1', codecs)
    expect(b.txs[0].fee).toEqual([])
  })
})
