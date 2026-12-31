import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import { fromBech32, toBech32 } from '@cosmjs/encoding'
import { NATIVE_DENOM } from '../../core/encode'
import { fieldOf } from '../../core/encode/fields'
import type { Db, Trx } from '../../core/types'

export const VALIDATOR_KEYS = 'validator_keys'

const ACCOUNT_HRP = 'verana'
const VALOPER_HRP = 'veranavaloper'
const CONSENSUS_HRP = 'veranavalcons'

// A validator's addresses: the account, the operator address and the consensus address of its key
export interface ValidatorKeys {
  account: string
  valoper: string
  consensusAddress: string
  createdHeight: number
}

// `veranavalcons` of an ed25519 public key: the first 20 bytes of its SHA-256
export const consensusAddressOf = (pubkey: Uint8Array): string =>
  toBech32(CONSENSUS_HRP, createHash('sha256').update(pubkey).digest().subarray(0, 20))

// The operator address has the bytes of the account
export const valoperOf = (account: string): string => toBech32(VALOPER_HRP, fromBech32(account).data)

// The account form of an account or operator address (any case), null when it is not a bech32 address
export function canonicalAccount(address: string): string | null {
  try {
    return toBech32(ACCOUNT_HRP, fromBech32(address).data)
  } catch {
    return null
  }
}

const ED25519 = '/cosmos.crypto.ed25519.PubKey'

// The bytes of an ed25519 public key in proto JSON (`{"@type", "key"}`), null for another key type
export function ed25519Key(any: unknown): Uint8Array | null {
  if (any === null || typeof any !== 'object') return null
  if ((any as Record<string, unknown>)['@type'] !== ED25519) return null
  const key = fieldOf(any, 'key')
  if (typeof key !== 'string') return null
  const bytes = Buffer.from(key, 'base64')
  return bytes.length === 32 ? new Uint8Array(bytes) : null
}

export const accountOfValoper = (valoper: string): string => toBech32(ACCOUNT_HRP, fromBech32(valoper).data)

// Records the keys of a validator account; the consensus address is its primary key
export async function putValidatorKeys(trx: Trx, keys: Omit<ValidatorKeys, 'valoper'>): Promise<ValidatorKeys> {
  const valoper = valoperOf(keys.account)
  await trx(VALIDATOR_KEYS)
    .insert({
      consensus_address: keys.consensusAddress.toLowerCase(),
      account: keys.account.toLowerCase(),
      valoper,
      created_height: String(keys.createdHeight),
    })
    .onConflict('consensus_address')
    .merge({ account: keys.account.toLowerCase(), valoper })
  return { ...keys, valoper }
}

// The account of a consensus address (slashing events), null when unknown
export async function accountOfConsensus(db: Db, consensusAddress: string): Promise<string | null> {
  const row = (await db(VALIDATOR_KEYS).where('consensus_address', consensusAddress.toLowerCase()).first('account')) as
    | { account: string }
    | undefined
  return row?.account ?? null
}

// The consensus address last recorded for an account, null when none
export async function consensusOfAccount(db: Db, account: string): Promise<string | null> {
  const row = (await db(VALIDATOR_KEYS)
    .where('account', account.toLowerCase())
    .orderBy('created_height', 'desc')
    .first('consensus_address')) as { consensus_address: string } | undefined
  return row?.consensus_address ?? null
}

const BOND_DENOM = 'bond_denom'

// The staking bond denom the genesis names
export async function putBondDenom(trx: Trx, denom: string): Promise<void> {
  await trx('poa_settings').insert({ key: BOND_DENOM, value: denom }).onConflict('key').merge()
}

// The denom of the tokens of a seat: the bond denom of the last genesis that named one
export async function bondDenomOf(db: Db): Promise<string> {
  const row = (await db('poa_settings').where('key', BOND_DENOM).first('value')) as { value: string } | undefined
  return row?.value ?? NATIVE_DENOM
}
