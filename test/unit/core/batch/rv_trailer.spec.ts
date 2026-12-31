import { describe, expect, test } from '@jest/globals'
import { splitBlock } from '../../../../src/core/batch/split'
import { authzExec, block, lookupOf, msg, POLICY, tx, types, vpr } from '../../../fixtures/core/batch/build'

const STORE = '/verana.di.v1.MsgStoreDigest'
const ISSUE = '/verana.ac.v1.MsgRecordCredentialIssuance'

describe('RV: the expire_digest that precedes a store_digest', () => {
  test('L1209 step 4: after an issuance with no credential_digest it stays with the store, not with the issuance', () => {
    const issue = msg(ISSUE, { signer: POLICY, schema_id: '2' })
    const store = msg(STORE, { signer: POLICY, digest: 'D2', vs_id: '5' })
    const issued = vpr('ac', 'credential_issuance', { exchange_id: 'x', schema_id: '2' })
    const expired = vpr('di', 'expire_digest', { digest: 'D2', vs_id: '5', expires: 't' })
    const stored = vpr('di', 'store_digest', { digest: 'D2', vs_id: '5' }, 0)

    const out = splitBlock(block([tx([authzExec(issue, store)], [issued, expired, stored])]), lookupOf()).slice(1, -1)

    expect(types(out)).toEqual([['credential_issuance'], ['expire_digest', 'store_digest']])
  })
})
