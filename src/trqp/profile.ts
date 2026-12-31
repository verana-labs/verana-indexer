import { Buffer } from 'node:buffer'
import { trqpSchemas } from './schemas'

// IDX-TRQP-QRY-3: the descriptor file, byte for byte
export const profile = (): { status: 200; contentType: string; bytes: Buffer } => ({
  status: 200,
  contentType: 'application/json',
  bytes: trqpSchemas().profileBytes,
})
