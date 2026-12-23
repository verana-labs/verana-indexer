// The checks of a credential (IDX-VT-EVAL-3) as data: their order, what each one needs and fails with when an input is
// missing, and whether it counts in the names rule. The tests themselves are in credential.ts. Reordering checks,
// moving a failure code or moving an exclusion position is a change of one line here. The rule ids TR-2 and TR-3 follow
// the indexer spec as it states them; only verifiable-trust-spec#94, still open, words them.
import type { FailureCode } from './types'

export type CheckId =
  | 'subject'
  | 'issuerProof'
  | 'schema'
  | 'conformance'
  | 'vtjscSigner'
  | 'whitelist'
  | 'validity'
  | 'anchoring'
  | 'issuerAuth'
  | 'holder'
  | 'exclusion'

export type InputId =
  | 'subjectMatch'
  | 'issuerMatch'
  | 'issuerDocument'
  | 'schemaRecord'
  | 'schemaJson'
  | 'document'
  | 'vtjscRecord'
  | 'vtjscSignerMatch'
  | 'vtjscDocument'
  | 'anchoring'

export type ExclusionPosition = 'ISSUER' | 'VALIDATOR' | 'HOLDER'

// The check fails with `code` and `rule` when `input` is absent; `unknownCode` replaces the code while the indexed
// history is incomplete
export interface Need {
  input: InputId
  code: FailureCode
  rule: string
  unknownCode?: FailureCode
}

export interface CheckRow {
  id: CheckId
  needs: readonly Need[]
  // the check counts in the names rule
  names: boolean
  // a failure with one of these codes still counts as a pass for the names rule
  namesAlso?: readonly FailureCode[]
}

const need = (input: InputId, code: FailureCode, rule: string, unknownCode?: FailureCode): Need => ({
  input,
  code,
  rule,
  ...(unknownCode ? { unknownCode } : {}),
})

const SUBJECT = need('subjectMatch', 'SUBJECT_MISMATCH', 'VT-CRED-W3C-LINKED-VP')
const ISSUER_UNMATCHED = need('issuerMatch', 'IDENTIFIER_NOT_MATCHED', 'TR-10')

const ROWS: readonly CheckRow[] = [
  { id: 'subject', needs: [SUBJECT], names: true },
  {
    id: 'issuerProof',
    needs: [ISSUER_UNMATCHED, need('issuerDocument', 'DID_DOCUMENT_NOT_FETCHED', 'TR-2')],
    names: true,
  },
  { id: 'schema', needs: [need('schemaRecord', 'SCHEMA_NOT_RESOLVED', 'TR-3')], names: true },
  {
    id: 'conformance',
    needs: [
      need('schemaJson', 'CREDENTIAL_NOT_CONFORMANT', 'TR-3'),
      need('document', 'CREDENTIAL_NOT_CONFORMANT', 'TR-3'),
    ],
    names: true,
  },
  {
    id: 'vtjscSigner',
    needs: [
      need('schemaRecord', 'VTJSC_ISSUER_MISMATCH', 'TR-3'),
      need('vtjscRecord', 'VTJSC_ISSUER_MISMATCH', 'TR-3'),
      need('vtjscSignerMatch', 'VTJSC_ISSUER_MISMATCH', 'TR-3'),
      need('vtjscDocument', 'DID_DOCUMENT_NOT_FETCHED', 'TR-3'),
    ],
    names: true,
  },
  { id: 'whitelist', needs: [need('schemaRecord', 'ECOSYSTEM_NOT_WHITELISTED', 'TR-7')], names: true },
  { id: 'validity', needs: [], names: true, namesAlso: ['CREDENTIAL_EXPIRED'] },
  {
    id: 'anchoring',
    needs: [
      need('schemaRecord', 'NOT_ANCHORED', 'TR-4'),
      need('anchoring', 'NOT_ANCHORED', 'TR-4', 'ANCHORING_UNKNOWN'),
    ],
    names: true,
    namesAlso: ['DIGEST_EXPIRED'],
  },
  {
    id: 'issuerAuth',
    needs: [need('schemaRecord', 'ISSUER_NOT_AUTHORIZED', 'TR-5'), need('anchoring', 'ISSUER_NOT_AUTHORIZED', 'TR-5')],
    names: true,
  },
  { id: 'holder', needs: [], names: true },
  { id: 'exclusion', needs: [], names: false },
]

const IDS: readonly CheckId[] = [
  'subject',
  'issuerProof',
  'schema',
  'conformance',
  'vtjscSigner',
  'whitelist',
  'validity',
  'anchoring',
  'issuerAuth',
  'holder',
  'exclusion',
]

export interface CheckTable {
  // the checks in the order they are reported
  rows: readonly CheckRow[]
  // the check at which an exclusion of each position fails the credential (EXCLUDED; TR-9 when the only exclusions
  // found are of the HOLDER entry's own participation or corporation, else TR-12)
  exclusionAt: Readonly<Record<ExclusionPosition, CheckId>>
}

// A table has every check once
export function checkTable(table: CheckTable): CheckTable {
  const ids = table.rows.map((r) => r.id)
  const bad = IDS.filter((id) => ids.filter((x) => x === id).length !== 1)
  if (bad.length > 0 || ids.length !== IDS.length) {
    throw new Error(`the check table must hold every check once: ${bad.join(', ')}`)
  }
  return table
}

export const CHECK_TABLE: CheckTable = checkTable({
  rows: ROWS,
  exclusionAt: { ISSUER: 'exclusion', VALIDATOR: 'exclusion', HOLDER: 'exclusion' },
})
