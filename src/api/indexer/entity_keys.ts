import { toBech32 } from '@cosmjs/encoding'
import {
  accountParser,
  enumParser,
  ParseError,
  type Parser,
  parseDigest,
  parseUint64,
  parseUint64OrZero,
} from '../framework'

// Entity types served by a history method of their own
export const OWN_HISTORY_TYPES = [
  'VERIFIABLE_SERVICE',
  'CORPORATION',
  'ECOSYSTEM',
  'CREDENTIAL_SCHEMA',
  'ACCREDITATION',
  'TRUST_DEPOSIT',
  'PARTICIPATION_TRUST_DEPOSIT',
  'EXCHANGE_RATE',
] as const

// Entity types served by Get Entity History
export const SERVED_TYPES = [
  'GOVERNANCE_FRAMEWORK_VERSION',
  'GOVERNANCE_FRAMEWORK_DOCUMENT',
  'ECOSYSTEM_ACCEPTANCE',
  'ECOSYSTEM_BAR',
  'DIGEST',
  'EXCHANGE_RECORD',
  'DELEGATE_AUTHORIZATION',
  'FEE_GRANT',
  'SPONSORSHIP',
  'SPONSOR_FAILURE',
  'EXCHANGE_RATE_AUTHORIZATION',
  'EPOCH',
  'MODULE_PARAMS',
  'NETWORK_GOVERNANCE',
  'GROUP',
  'GROUP_PROPOSAL',
  'VALIDATOR',
] as const

export type ServedType = (typeof SERVED_TYPES)[number]

const fail = (message: string): never => {
  throw new ParseError(message)
}

const own = new Set<string>(OWN_HISTORY_TYPES)
const served = enumParser(SERVED_TYPES)

// entity_type: an unknown name is malformed, a type with its own history method is refused
export const entityTypeParser: Parser<ServedType> = (raw) => {
  if (own.has(raw)) return fail('has its own history method')
  return served(raw)
}

const id: Parser<string> = (raw) => parseUint64(raw).toString()

const epoch: Parser<string> = (raw) => parseUint64OrZero(raw).toString()

const verana = accountParser('verana')
const valoper = accountParser('veranavaloper')

// The account form of an account or operator address, lower case
const validator: Parser<string> = (raw) => {
  for (const [parse, toAccount] of [
    [verana, false],
    [valoper, true],
  ] as const) {
    try {
      const parsed = parse(raw)
      return toAccount ? toBech32('verana', parsed.bytes) : parsed.text
    } catch (error) {
      if (!(error instanceof ParseError)) throw error
    }
  }
  return fail('must be a bech32 account or operator address')
}

const moduleName = enumParser(['ac', 'co', 'cs', 'de', 'di', 'ds', 'ec', 'gf', 'td', 'vs', 'xr'])

const network: Parser<string> = (raw) => (raw === 'network' ? raw : fail('must be "network"'))

const digest: Parser<string> = (raw) => parseDigest(raw).text

// parts joined by `/`, each with its own parser
const composite =
  (...parts: Parser<string>[]): Parser<string> =>
  (raw) => {
    const pieces = raw.split('/')
    if (pieces.length !== parts.length) return fail(`must have ${parts.length} parts separated by "/"`)
    return pieces
      .map((piece, i) => {
        try {
          return parts[i](piece)
        } catch (error) {
          if (error instanceof ParseError) return fail(`part ${i + 1} ${error.message}`)
          throw error
        }
      })
      .join('/')
  }

const account: Parser<string> = (raw) => verana(raw).text

// The key format of each served type (spec ActivityItem table); the result is the canonical key
export const KEY_PARSERS: Record<ServedType, Parser<string>> = {
  GOVERNANCE_FRAMEWORK_VERSION: id,
  GOVERNANCE_FRAMEWORK_DOCUMENT: id,
  ECOSYSTEM_ACCEPTANCE: composite(id, id),
  ECOSYSTEM_BAR: composite(id, id),
  DIGEST: digest,
  EXCHANGE_RECORD: id,
  DELEGATE_AUTHORIZATION: composite(id, account),
  FEE_GRANT: composite(id, account),
  SPONSORSHIP: composite(id, id),
  SPONSOR_FAILURE: id,
  EXCHANGE_RATE_AUTHORIZATION: composite(id, account),
  EPOCH: epoch,
  MODULE_PARAMS: moduleName,
  NETWORK_GOVERNANCE: network,
  GROUP: id,
  GROUP_PROPOSAL: id,
  VALIDATOR: validator,
}
