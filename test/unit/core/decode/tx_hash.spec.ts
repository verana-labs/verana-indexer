import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import { txHash } from '../../../../src/core/decode/tx_hash'

describe('txHash', () => {
  it('is the upper-case hex SHA-256 of the tx bytes', () => {
    const bytes = Buffer.from('hello verana')
    expect(txHash(bytes.toString('base64'))).toBe(createHash('sha256').update(bytes).digest('hex').toUpperCase())
  })

  it('is 64 characters of upper hex', () => {
    expect(txHash('AAEC')).toMatch(/^[0-9A-F]{64}$/)
  })

  it('matches an independently computed hash of a recorded tx', () => {
    const b64 =
      'CpMBCpABChwvY29zbW9zLmJhbmsudjFiZXRhMS5Nc2dTZW5kEnAKLXZlcmFuYTE2bXpleXU5bDZrdWEyY2RnOXgwams1ZzZlN2gwa2s4cTZ1YWR1NBItdmVyYW5hMXV2aGMzcHF1cWN6bjBkNmhleThrMHBqbWEybWZ3ZHE0MG4wZWhqGhAKBHV2bmESCDUwMDAwMDAwEmUKTgpGCh8vY29zbW9zLmNyeXB0by5zZWNwMjU2azEuUHViS2V5EiMKIQI2+DYiOXACm8YvkQo7Pof57tsppxX2hapObjqnJezp+RIECgIIARITCg0KBHV2bmESBTc3NjQ0EJi9CRpAS/lZI1JB2VZcoSIpNXq3bqPFtnCBjM4VjdcaVDzRxM5kltrd8wDAhQql0s4Ku782xdjv/fVFrEDYM2qWr0r+LA=='
    expect(txHash(b64)).toBe('6FCD355595D19CF9444F1321E6A4FB05B91A09E1E8A7704E94790572ACE659D5')
  })

  it('rejects input that is not base64', () => {
    expect(() => txHash('not base64!')).toThrow()
    expect(() => txHash('abc')).toThrow()
  })
})
