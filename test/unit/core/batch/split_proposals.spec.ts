import { describe, expect, test } from '@jest/globals'
import { splitBlock, splitBlockWithProposals } from '../../../../src/core/batch/split'
import { block, exec, groupExec, grp, loadBlock, lookupOf, msg, submit, tx } from '../../../fixtures/core/batch/build'

describe('splitBlockWithProposals', () => {
  test('block 27: every proposal the block submitted comes back, nested ones included', () => {
    const b = loadBlock('nested_submit_27')
    const out = splitBlockWithProposals(b, lookupOf())
    expect([...out.proposals.keys()]).toEqual(['2', '3'])
    expect(out.batches).toEqual(splitBlock(b, lookupOf()))
  })

  test('a submit nested in a proposal that came from the lookup is returned too', () => {
    const inner = msg('/verana.vs.v1.MsgUpdateParams')
    const b = block([tx([groupExec(7)], [grp('EventSubmitProposal', { proposal_id: 8 }), exec(7)])])
    const out = splitBlockWithProposals(b, lookupOf({ '7': [submit([inner], false)] }))
    expect([...out.proposals.keys()]).toEqual(['8'])
    expect(out.proposals.get('8')?.messages).toEqual([inner])
  })
})
