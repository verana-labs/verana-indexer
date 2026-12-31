export const GROUP_MSG_TYPES = {
  CreateCorporation: '/verana.co.v1.MsgCreateCorporation',
  SubmitProposal: '/cosmos.group.v1.MsgSubmitProposal',
  Vote: '/cosmos.group.v1.MsgVote',
  Exec: '/cosmos.group.v1.MsgExec',
  WithdrawProposal: '/cosmos.group.v1.MsgWithdrawProposal',
  UpdateGroupMembers: '/cosmos.group.v1.MsgUpdateGroupMembers',
  UpdateGroupMetadata: '/cosmos.group.v1.MsgUpdateGroupMetadata',
  UpdateGroupAdmin: '/cosmos.group.v1.MsgUpdateGroupAdmin',
  UpdateGroupPolicyDecisionPolicy: '/cosmos.group.v1.MsgUpdateGroupPolicyDecisionPolicy',
  UpdateGroupPolicyMetadata: '/cosmos.group.v1.MsgUpdateGroupPolicyMetadata',
  UpdateGroupPolicyAdmin: '/cosmos.group.v1.MsgUpdateGroupPolicyAdmin',
  LeaveGroup: '/cosmos.group.v1.MsgLeaveGroup',
} as const

export const GROUP_EVENT_TYPES = {
  CreateGroup: 'cosmos.group.v1.EventCreateGroup',
  CreateGroupPolicy: 'cosmos.group.v1.EventCreateGroupPolicy',
  SubmitProposal: 'cosmos.group.v1.EventSubmitProposal',
  Vote: 'cosmos.group.v1.EventVote',
  Exec: 'cosmos.group.v1.EventExec',
  WithdrawProposal: 'cosmos.group.v1.EventWithdrawProposal',
  ProposalPruned: 'cosmos.group.v1.EventProposalPruned',
  UpdateGroup: 'cosmos.group.v1.EventUpdateGroup',
  UpdateGroupPolicy: 'cosmos.group.v1.EventUpdateGroupPolicy',
  // A leave emits only this event, never EventUpdateGroup.
  LeaveGroup: 'cosmos.group.v1.EventLeaveGroup',
} as const
