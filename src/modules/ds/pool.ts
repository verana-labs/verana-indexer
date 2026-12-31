import { createHash } from 'node:crypto'
import { toBech32 } from '@cosmjs/encoding'

const ACCOUNT_HRP = 'verana'

// The address of a module account: the first 20 bytes of the SHA-256 of the module name. The genesis lists no account
// for the distribution pool, so the address comes from the rule of the SDK, not from a stored string.
export const moduleAccount = (name: string): string =>
  toBech32(ACCOUNT_HRP, createHash('sha256').update(name).digest().subarray(0, 20))

export const DS_MODULE = 'ds'

// The distribution pool: where the deposit-bound part of every fee goes and where the payouts come from
export const dsPoolAccount = (): string => moduleAccount(DS_MODULE)
