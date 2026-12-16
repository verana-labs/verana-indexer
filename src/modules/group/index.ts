import { defineModule } from '../../core/types'
import { m2Todo } from '../_m2_todo'
import { GROUP, GROUP_PROPOSAL } from './entities'
import { seedGroups } from './genesis'
import { createGroup, createPolicy, leaveGroup, updateGroup, updatePolicy } from './group_events'
import { exec, proposalPruned, submitProposal, tallyError, vote, withdrawProposal } from './proposal_events'
import { voteTally } from './tick'

const handlers = {
  'group/cosmos.group.v1.EventCreateGroup': createGroup,
  'group/cosmos.group.v1.EventCreateGroupPolicy': createPolicy,
  'group/cosmos.group.v1.EventUpdateGroup': updateGroup,
  'group/cosmos.group.v1.EventUpdateGroupPolicy': updatePolicy,
  'group/cosmos.group.v1.EventLeaveGroup': leaveGroup,
  'group/cosmos.group.v1.EventSubmitProposal': submitProposal,
  'group/cosmos.group.v1.EventVote': vote,
  'group/cosmos.group.v1.EventWithdrawProposal': withdrawProposal,
  'group/cosmos.group.v1.EventExec': exec,
  'group/cosmos.group.v1.EventProposalPruned': proposalPruned,
  'group/cosmos.group.v1.EventTallyError': tallyError,
}

export default defineModule({
  name: 'group',
  entities: [GROUP, GROUP_PROPOSAL],
  handlers,
  skips: m2Todo('group'),
  seed: seedGroups,
  seedAfter: ['co'],
  ticks: [voteTally],
})
