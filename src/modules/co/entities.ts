import { encoders } from '../../core/encode'
import { type EntityDef, type Fields, type RouteHook } from '../../core/types'
import { derived, modifiedField, stored } from '../_fields'
import { asNumber, unique } from '../_values'
import { ecosystemOfId } from '../ec/entities'

export const CORPORATION_TYPE = 'CORPORATION'
export const GOVERNANCE_FRAMEWORK_VERSION_TYPE = 'GOVERNANCE_FRAMEWORK_VERSION'
export const GOVERNANCE_FRAMEWORK_DOCUMENT_TYPE = 'GOVERNANCE_FRAMEWORK_DOCUMENT'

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

// The fields the response keeps for M2 are id, policy_address, created, language, vs_id and the derived ones; the other
// stored fields belong to later milestones and are written here because the create item carries them
export const CORPORATION: EntityDef = {
  type: CORPORATION_TYPE,
  table: 'corporation',
  key: { kind: 'chain_id', parts: ['id'], reusable: false },
  deletable: false,
  fields: [
    stored('id', 'int8', encoders.int64, { source: 'event corporation_id' }),
    stored('policy_address', 'text', encoders.text, { source: 'event policy_address' }),
    stored('created', 'int8', encoders.time('seconds'), { source: 'event now' }),
    stored('language', 'text', encoders.text, { source: 'decoded MsgCreateCorporation language' }),
    stored('vs_id', 'int8', encoders.int64, { source: 'event vs_id' }),
    stored('active_version', 'int4', encoders.int32, { source: '1 at creation; not served in M2' }),
    stored('sponsor_corporation_id', 'int8', encoders.int64, {
      nullable: true,
      source: 'null at creation; not served in M2',
    }),
    stored('accepted_ngf_version', 'int4', encoders.int32, { source: 'event accepted_ngf_version; not served in M2' }),
    stored('acceptance_deadline', 'int8', encoders.time('seconds'), {
      nullable: true,
      source: 'null at creation; not served in M2',
    }),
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
  ],
  route: corporationRoute,
}

// Corporation of a version: its own `corporation_id`, linked to the entry of the corporation; the version of an
// ecosystem links the entry of the ecosystem and its owner
const gfvRoute: RouteHook = async (ctx, entry) => {
  const ecosystem = asNumber(entry.fields.ecosystem_id)
  if (ecosystem !== null) return ecosystemOfId(ctx, ecosystem, entry.validFrom)
  const id = asNumber(entry.fields.corporation_id)
  const owner = id === null ? undefined : await ctx.store.get(ctx.trx, CORPORATION, id, entry.validFrom)
  return {
    vsIds: unique([asNumber(owner?.fields.vs_id)]),
    corporationIds: id === null ? [] : [id],
    corpAll: id !== null,
    vidRefs: [],
    accounts: [],
    exchangeId: null,
    network: false,
  }
}

// Minimal CGF version: M3b extends it
export const GOVERNANCE_FRAMEWORK_VERSION: EntityDef = {
  type: GOVERNANCE_FRAMEWORK_VERSION_TYPE,
  table: 'governance_framework_version',
  key: { kind: 'chain_id', parts: ['id'], reusable: false },
  deletable: false,
  fields: [
    stored('id', 'int8', encoders.int64, { source: 'event gfv_id' }),
    stored('ecosystem_id', 'int8', encoders.int64, { nullable: true, source: 'null for a corporation version' }),
    stored('corporation_id', 'int8', encoders.int64, { nullable: true, source: 'event corporation_id' }),
    stored('created', 'int8', encoders.time('seconds'), {
      nullable: true,
      source: 'event now; null when genesis has none',
    }),
    stored('version', 'int4', encoders.int32, { source: '1 at creation' }),
    stored('active_since', 'int8', encoders.time('seconds'), {
      nullable: true,
      source: 'block time in whole seconds; null when genesis has none',
    }),
    stored('acceptance_deadline', 'int8', encoders.time('seconds'), { nullable: true, source: 'null at creation' }),
  ],
  route: gfvRoute,
}

// A document belongs to the corporation of its version
const gfdRoute: RouteHook = async (ctx, entry, source) => {
  const version = await ctx.store.get(
    ctx.trx,
    GOVERNANCE_FRAMEWORK_VERSION,
    Number(entry.fields.gfv_id),
    entry.validFrom
  )
  return gfvRoute(ctx, { ...entry, fields: version?.fields ?? {} }, source)
}

// Minimal CGF document: M3b extends it
export const GOVERNANCE_FRAMEWORK_DOCUMENT: EntityDef = {
  type: GOVERNANCE_FRAMEWORK_DOCUMENT_TYPE,
  table: 'governance_framework_document',
  key: { kind: 'chain_id', parts: ['id'], reusable: false },
  deletable: false,
  fields: [
    stored('id', 'int8', encoders.int64, { source: 'event gfd_id' }),
    stored('gfv_id', 'int8', encoders.int64, { source: 'event gfv_id' }),
    stored('created', 'int8', encoders.time('seconds'), {
      nullable: true,
      source: 'event now; null when genesis has none',
    }),
    stored('language', 'text', encoders.text, { source: 'decoded MsgCreateCorporation language' }),
    stored('url', 'text', encoders.text, { source: 'decoded doc_url' }),
    stored('digest_sri', 'text', encoders.text, { source: 'decoded doc_digest_sri' }),
  ],
  route: gfdRoute,
}
