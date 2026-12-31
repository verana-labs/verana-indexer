import { attrOf } from '../../core/batch/msg_fields'
import { encoders } from '../../core/encode'
import { fieldOf } from '../../core/encode/fields'
import { policyAt, policyOfGroup } from '../../core/store/policy_map'
import {
  type BlockCtx,
  type ChainEvent,
  type EntityDef,
  emptyRouting,
  type ItemSource,
  type RouteHook,
  type Routing,
  type Version,
} from '../../core/types'
import { derived, stored } from '../_fields'
import { membersAt } from './members'

export const GROUP_TYPE = 'GROUP'
export const GROUP_PROPOSAL_TYPE = 'GROUP_PROPOSAL'

const isCreateCorporation = (ev: ChainEvent): boolean => ev.type === 'create_corporation'

// The corporation a create batch makes: the group events precede its closing event (A4)
function createdCorporation(source: ItemSource): number | null {
  const ev = source.batch?.events.find(isCreateCorporation)
  const id = ev ? attrOf(ev, 'corporation_id') : null
  return id === null ? null : Number(id)
}

const addresses = (list: unknown): string[] => {
  if (!Array.isArray(list)) return []
  return list.map((m) => fieldOf(m, 'address')).filter((a): a is string => typeof a === 'string' && a !== '')
}

// Members a GROUP item adds, removes or re-weights (members of the create message, member updates, a leaver, the
// seeded members of a genesis group)
async function memberAccounts(ctx: BlockCtx, entry: Version, source: ItemSource): Promise<string[]> {
  if (source.origin === 'GENESIS')
    return (await membersAt(ctx.trx, entry.entryId, entry.validFrom)).map((m) => m.address)
  const msg = source.batch?.msg
  const out = msg
    ? [...addresses(fieldOf(msg.value, 'members')), ...addresses(fieldOf(msg.value, 'member_updates'))]
    : []
  if (source.event && source.event.type === 'cosmos.group.v1.EventLeaveGroup') {
    const leaver = attrOf(source.event, 'address')
    if (leaver) out.push(leaver)
  }
  return out
}

// Corporation group: every entry of the corporation. Council group: network scope.
export const groupRoute: RouteHook = async (ctx, entry, source) => {
  const policy = await policyOfGroup(ctx.trx, entry.entryId, entry.validFrom)
  const routing: Routing = emptyRouting()
  if (policy?.council) routing.network = true
  else {
    const corporation = policy?.corporationId ?? createdCorporation(source)
    if (corporation !== null) {
      routing.corporationIds = [corporation]
      routing.corpAll = true
    }
  }
  routing.accounts = await memberAccounts(ctx, entry, source)
  return routing
}

// Group and policy state. Members are in `group_members`. Only corporation groups and the council group are stored.
export const GROUP: EntityDef = {
  type: GROUP_TYPE,
  table: 'group_state',
  key: { kind: 'chain_id', parts: ['group_id'], reusable: false },
  deletable: false,
  fields: [
    stored('group_id', 'int8', encoders.int64, { source: 'event group_id' }),
    stored('version', 'int8', encoders.int64, { source: 'plus one per group-changing event' }),
    stored('total_weight', 'text', encoders.text, { source: 'sum of the member weights' }),
    stored('metadata', 'text', encoders.text, { source: 'decoded group message' }),
    stored('created_at', 'time', encoders.time('sub'), { source: 'block time' }),
    stored('policy_address', 'text', encoders.text, { source: 'event address of EventCreateGroupPolicy' }),
    stored('policy_version', 'int8', encoders.int64, { source: 'plus one per policy-changing event' }),
    stored('decision_policy', 'jsonb', encoders.json, { source: 'decoded decision policy, proto JSON with @type' }),
    stored('policy_metadata', 'text', encoders.text, { source: 'decoded policy message' }),
    stored('policy_created_at', 'time', encoders.time('sub'), { source: 'block time' }),
    derived('members', 'rows of group_members at the response block'),
    derived('corporation_id', 'corporation of the policy map; null for the council group'),
  ],
  route: groupRoute,
}

// Corporation or council of the policy that owns the proposal
export const proposalRoute: RouteHook = async (ctx, entry) => {
  const address = entry.fields.group_policy_address
  const policy = typeof address === 'string' ? await policyAt(ctx.trx, address, entry.validFrom) : null
  const routing = emptyRouting()
  if (policy?.council) routing.network = true
  else if (policy?.corporationId !== null && policy !== null) {
    routing.corporationIds = [policy.corporationId as number]
    routing.corpAll = true
  }
  return routing
}

// A proposal. `modified_at`, `council_proposal_id`, `executed_height` and `exec_tx_hash` are the indexer's own columns:
// they are written to the store and not carried by items.
export const GROUP_PROPOSAL: EntityDef = {
  type: GROUP_PROPOSAL_TYPE,
  table: 'group_proposal',
  key: { kind: 'chain_id', parts: ['proposal_id'], reusable: false },
  deletable: false,
  fields: [
    stored('id', 'int8', encoders.int64, { source: 'event proposal_id' }),
    stored('group_policy_address', 'text', encoders.text, { source: 'decoded MsgSubmitProposal' }),
    stored('metadata', 'text', encoders.text, { source: 'decoded MsgSubmitProposal' }),
    stored('proposers', 'text[]', encoders.json, { source: 'decoded MsgSubmitProposal' }),
    stored('submit_time', 'time', encoders.time('sub'), { source: 'block time' }),
    stored('group_version', 'int8', encoders.int64, { source: 'group version at submission' }),
    stored('group_policy_version', 'int8', encoders.int64, { source: 'policy version at submission' }),
    stored('status', 'text', encoders.text, { source: 'PROPOSAL_STATUS_* name' }),
    stored('final_tally_result', 'jsonb', encoders.json, { source: 'tally when the proposal closes' }),
    stored('voting_period_end', 'time', encoders.time('sub'), { source: 'submit_time plus the voting period' }),
    stored('executor_result', 'text', encoders.text, { source: 'PROPOSAL_EXECUTOR_RESULT_* name' }),
    stored('messages', 'jsonb', encoders.json, { source: 'captured messages of the proposal' }),
    stored('title', 'text', encoders.text, { source: 'decoded MsgSubmitProposal' }),
    stored('summary', 'text', encoders.text, { source: 'decoded MsgSubmitProposal' }),
    stored('executed_height', 'int8', encoders.int64, {
      nullable: true,
      source: 'block of the EventExec with SUCCESS',
    }),
    stored('exec_tx_hash', 'text', encoders.text, {
      nullable: true,
      source: 'transaction of the EventExec with SUCCESS',
    }),
    stored('council_proposal_id', 'int8', encoders.int64, {
      nullable: true,
      source: 'council proposal the executed message acts on',
    }),
    stored('modified_at', 'time', encoders.time('sub'), { source: 'time of the last change, silent ones included' }),
    derived('corporation_id', 'corporation of the policy map; null for the council'),
    derived('council', 'the policy is the council account'),
    derived('tally', 'indexed votes weighted by the current membership'),
    derived('earliest_execution', 'submit_time plus min_execution_period'),
    derived('decision', 'required_yes_weight, missing_yes_weight, can_still_pass'),
    derived('voter_vote', 'the vote of vote_of'),
  ],
  route: proposalRoute,
}

export const GROUP_VOTES = 'group_votes'
