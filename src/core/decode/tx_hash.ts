import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'

const BASE64 = /^[A-Za-z0-9+/]*={0,2}$/

// SHA-256 of the tx bytes, upper-case hex
export function txHash(base64Tx: string): string {
  if (base64Tx.length % 4 !== 0 || !BASE64.test(base64Tx)) throw new Error('tx is not base64')
  return createHash('sha256').update(Buffer.from(base64Tx, 'base64')).digest('hex').toUpperCase()
}
