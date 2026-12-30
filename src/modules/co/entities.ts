import { encoders } from '../../core/encode'
import { type EntityDef, type Fields, type RouteHook } from '../../core/types'
import { derived, modifiedField, proxied, stored } from '../_fields'
import { asNumber, unique } from '../_values'

export const CORPORATION_TYPE = 'CORPORATION'

// Versions and documents moved to gf
export {
  GOVERNANCE_FRAMEWORK_DOCUMENT,
  GOVERNANCE_FRAMEWORK_DOCUMENT_TYPE,
  GOVERNANCE_FRAMEWORK_VERSION,
  GOVERNANCE_FRAMEWORK_VERSION_TYPE,
} from '../gf/entities'

// The corporation, its entry and the former entry of an update, all its entries; the signer is added by the item writer
export const corporationRoute: RouteHook = async (ctx, entry) => {
  const fields: Fields = entry.fields
  const before = await ctx.store.get(ctx.trx, CORPORATION, entry.entryId, entry.validFrom)
  return {
    vsIds: unique([asNumber(fields.vs_id), asNumber(before?.fields.vs_id)]),
    corporationIds: [entry.entryId],
    corpAll: true,
    vidRefs: [],
    accounts: [],
    exchangeId: null,
    network: false,
  }
}

// A corporation; the sponsor is stored because the create item carries it
export const CORPORATION: EntityDef = {
  type: CORPORATION_TYPE,
  table: 'corporation',
  key: { kind: 'chain_id', parts: ['id'], reusable: false },
  deletable: false,
  fields: [
    stored('id', 'int8', encoders.int64, { source: 'event corporation_id' }),
    stored('policy_address', 'text', encoders.text, { source: 'event policy_address' }),
    stored('created', 'time', encoders.time('seconds'), { source: 'event now' }),
    stored('language', 'text', encoders.text, { source: 'decoded MsgCreateCorporation language' }),
    stored('vs_id', 'int8', encoders.int64, { nullable: true, source: 'event vs_id; null without an identifier' }),
    stored('active_version', 'int4', encoders.int32, { source: '1 at creation; increase event' }),
    stored('sponsor_corporation_id', 'int8', encoders.int64, {
      nullable: true,
      source: 'null at creation',
    }),
    stored('accepted_ngf_version', 'int4', encoders.int32, { source: 'event accepted_ngf_version; accept event' }),
    stored('acceptance_deadline', 'time', encoders.time('seconds'), {
      nullable: true,
      source: 'null at creation; increase event',
    }),
    stored('creation_fee', 'jsonb', encoders.json, { nullable: true, source: 'event creation_fee; null from genesis' }),
    modifiedField(),
    derived('vid', 'vid of vs_id at the response block'),
    derived('group_id', 'group of policy_address from the policy map'),
    derived('council_member', 'policy_address is a member of the council group at the response block'),
    derived('verifiable_service_count', 'entries owned by the corporation at the response block'),
    derived(
      'controlled_ecosystem_ids',
      'ecosystems whose vs_id is owned by the corporation at the response block, ascending'
    ),
    derived('group', 'member_count, total_weight and decision_policy of the corporation group'),
    derived('open_proposals', 'submitted proposals of policy_address whose voting period has not ended'),
    derived('sponsorship_active', 'the elected sponsor has a live active sponsorship of the corporation'),
    derived('delegate_count', 'live delegate authorizations of the corporation at the response block'),
    proxied('spendable_balance', 'the bank spendable balance of policy_address at the response block, every page'),
  ],
  route: corporationRoute,
}
