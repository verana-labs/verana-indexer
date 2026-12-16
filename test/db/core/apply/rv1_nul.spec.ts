import { Buffer } from 'node:buffer'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { MsgSubmitProposal, MsgUpdateGroupMetadata } from 'cosmjs-types/cosmos/group/v1/tx'
import { createCodecs } from '../../../../src/core/decode/codecs'
import type { ChainEvent, DecodedMsg } from '../../../../src/core/types'
import { blk, genesisDoc, MemorySource, SEC, T0, tx } from '../../../fixtures/core/apply/blocks'
import { control } from '../../../fixtures/modules_m1a/control'
import type { TestDb } from '../harness'
import { makeApplier, openApplierDb } from './helpers'

let t: TestDb

beforeEach(async () => {
  control.reset()
  t = await openApplierDb()
})
afterEach(async () => {
  await t.close()
})

const group = (type: string, attrs: Record<string, string>): ChainEvent => ({
  type: `cosmos.group.v1.${type}`,
  attrs: Object.fromEntries(Object.entries(attrs).map(([k, v]) => [k, JSON.stringify(v)])),
  msgIndex: 0,
  mode: null,
  module: null,
  seq: 0,
})

// RV1-H1: a proposal of any group on the chain is captured; a NUL in a message string cannot be stored as jsonb
describe('RV1 NUL in a captured proposal message', () => {
  test('the codecs keep a NUL in a decoded string', () => {
    const inner = {
      typeUrl: MsgUpdateGroupMetadata.typeUrl,
      value: MsgUpdateGroupMetadata.encode(
        MsgUpdateGroupMetadata.fromPartial({ admin: 'verana1p', groupId: BigInt(1), metadata: 'a\u0000b' })
      ).finish(),
    }
    const submit = {
      typeUrl: MsgSubmitProposal.typeUrl,
      value: MsgSubmitProposal.encode(
        MsgSubmitProposal.fromPartial({ groupPolicyAddress: 'verana1p', proposers: ['verana1a'], messages: [inner] })
      ).finish(),
    }
    const decoded = createCodecs().decode(submit)
    expect((decoded.inner?.[0].value as { metadata: string }).metadata).toBe('a\u0000b')
    expect(Buffer.from(JSON.stringify(decoded.inner)).includes('\\u0000')).toBe(true)
  })

  test('a block that submits such a proposal is applied, not a fail-stop', async () => {
    const inner: DecodedMsg = {
      typeUrl: '/cosmos.group.v1.MsgUpdateGroupMetadata',
      value: { admin: 'verana1p', groupId: '1', metadata: 'a\u0000b' },
      inner: null,
    }
    const submit: DecodedMsg = {
      typeUrl: '/cosmos.group.v1.MsgSubmitProposal',
      value: { group_policy_address: 'verana1p', proposers: ['verana1a'], exec: 0 },
      inner: [inner],
    }
    const blocks = [blk(1, T0, { txs: [tx([group('EventSubmitProposal', { proposal_id: '1' })], {}, [submit])] })]
    const doc = genesisDoc('test-1', 1, T0 - 5n * SEC)
    const result = await makeApplier(t, new MemorySource(doc, blocks)).run()
    expect(result.error).toBeNull()
    expect(result.status).toBe('done')
    void SEC
  })
})
