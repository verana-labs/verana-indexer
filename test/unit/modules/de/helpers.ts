import { toBech32 } from '@cosmjs/encoding'

// A valid account of the chain whose bytes are all `n`
export const account = (n: number): string => toBech32('verana', new Uint8Array(20).fill(n))
