import { encoders } from '../../core/encode'
import { type EntityDef, type FieldEncoder, networkRouting, type RouteHook, type Routing } from '../../core/types'
import { derived, stored } from '../_fields'
import { asNumber, unique } from '../_values'
import { CORPORATION } from '../co/entities'
import { ecosystemOfId } from '../ec/entities'

export const GOVERNANCE_FRAMEWORK_VERSION_TYPE = 'GOVERNANCE_FRAMEWORK_VERSION'
export const GOVERNANCE_FRAMEWORK_DOCUMENT_TYPE = 'GOVERNANCE_FRAMEWORK_DOCUMENT'
export const ECOSYSTEM_ACCEPTANCE_TYPE = 'ECOSYSTEM_ACCEPTANCE'
export const NETWORK_GOVERNANCE_TYPE = 'NETWORK_GOVERNANCE'
export const NETWORK_KEY = 'network'

// bigint ids to decimal strings, in stored order
const idList: FieldEncoder = (value) =>
  value === null || value === undefined ? null : (value as (bigint | number | string)[]).map((v) => String(v))

// Document language folded to ASCII lower case, as the node keys it
export const languageKey = (tag: string): string =>
  tag.replace(/[A-Z]/g, (c) => String.fromCharCode(c.charCodeAt(0) + 32))

export const LANGUAGE_KEY_SQL = `translate(language, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz')`

// The owner of a version: its ecosystem, its corporation or the network
export const gfvRoute: RouteHook = async (ctx, entry) => {
  const ecosystem = asNumber(entry.fields.ecosystem_id)
  if (ecosystem !== null) return ecosystemOfId(ctx, ecosystem, entry.validFrom)
  const id = asNumber(entry.fields.corporation_id)
  if (id === null) return networkRouting()
  const owner = await ctx.store.get(ctx.trx, CORPORATION, id, entry.validFrom)
  return {
    vsIds: unique([asNumber(owner?.fields.vs_id)]),
    corporationIds: [id],
    corpAll: true,
    vidRefs: [],
    accounts: [],
    exchangeId: null,
    network: false,
  }
}

// A document belongs to the owner of its version
const gfdRoute: RouteHook = async (ctx, entry, source) => {
  const version = await ctx.store.get(
    ctx.trx,
    GOVERNANCE_FRAMEWORK_VERSION,
    Number(entry.fields.gfv_id),
    entry.validFrom
  )
  return gfvRoute(ctx, { ...entry, fields: version?.fields ?? {} }, source)
}

// An acceptance links the ecosystem entry and every entry of the accepting corporation
const acceptanceRoute: RouteHook = async (ctx, entry): Promise<Routing> => {
  const ecosystem = await ecosystemOfId(ctx, Number(entry.fields.ecosystem_id), entry.validFrom)
  const corporation = Number(entry.fields.corporation_id)
  return {
    vsIds: ecosystem.vsIds,
    corporationIds: [corporation],
    corpAll: true,
    vidRefs: [],
    accounts: [],
    exchangeId: null,
    network: false,
  }
}

// A version of a framework (both owners null for the network); never deleted
export const GOVERNANCE_FRAMEWORK_VERSION: EntityDef = {
  type: GOVERNANCE_FRAMEWORK_VERSION_TYPE,
  table: 'governance_framework_version',
  key: { kind: 'chain_id', parts: ['id'], reusable: false },
  deletable: false,
  fields: [
    stored('id', 'int8', encoders.int64, { source: 'event gfv_id' }),
    stored('ecosystem_id', 'int8', encoders.int64, {
      nullable: true,
      source: 'owner; null for a corporation or network version',
    }),
    stored('corporation_id', 'int8', encoders.int64, {
      nullable: true,
      source: 'owner; null for an ecosystem or network version',
    }),
    stored('created', 'time', encoders.time('seconds'), {
      source: 'block time in whole seconds; genesis time for a version created at genesis without one',
    }),
    stored('version', 'int4', encoders.int32, { source: 'decoded version; 1 at creation' }),
    stored('active_since', 'time', encoders.time('seconds'), {
      nullable: true,
      source: 'increase event; creation time for version 1 of an ecosystem or corporation; null for a draft',
    }),
    stored('acceptance_deadline', 'time', encoders.time('seconds'), {
      nullable: true,
      source: 'increase event; the exported subject deadline for the version in force at a restart; null otherwise',
    }),
    derived('subject', 'ECOSYSTEM, CORPORATION or NETWORK by the owner'),
    derived('in_force', 'the version in force of its subject at the response block'),
    derived('in_force_until', 'active_since of the next activated version of the same subject'),
    derived('documents', 'documents of the version, folded language order, then id'),
  ],
  route: gfvRoute,
}

// One document per version and folded language; `modified` is set by adds only
export const GOVERNANCE_FRAMEWORK_DOCUMENT: EntityDef = {
  type: GOVERNANCE_FRAMEWORK_DOCUMENT_TYPE,
  table: 'governance_framework_document',
  key: { kind: 'chain_id', parts: ['id'], reusable: false },
  deletable: false,
  fields: [
    stored('id', 'int8', encoders.int64, { source: 'event gfd_id' }),
    stored('gfv_id', 'int8', encoders.int64, { source: 'event gfv_id' }),
    stored('created', 'time', encoders.time('seconds'), {
      source: 'block time in whole seconds; genesis time for a document of a version created at genesis without one',
    }),
    stored('language', 'text', encoders.text, { source: 'decoded doc_language of the first add; never changes' }),
    stored('url', 'text', encoders.text, { source: 'decoded doc_url of the last add' }),
    stored('digest_sri', 'text', encoders.text, { source: 'decoded doc_digest_sri of the last add' }),
    stored('modified', 'time', encoders.time('sub'), {
      nullable: true,
      source: 'block time of the last add that set url and digest_sri; null for a create or genesis document',
    }),
    stored('creation_fee', 'jsonb', encoders.json, {
      nullable: true,
      source: 'creation_fee of the add that created the document; null for a first or genesis document',
    }),
  ],
  route: gfdRoute,
}

// The last version of an ecosystem's framework a corporation accepted, one entry per pair; never deleted
export const ECOSYSTEM_ACCEPTANCE: EntityDef = {
  type: ECOSYSTEM_ACCEPTANCE_TYPE,
  table: 'ecosystem_acceptance',
  key: { kind: 'composite', parts: ['ecosystem_id', 'corporation_id'], reusable: false },
  deletable: false,
  fields: [
    stored('ecosystem_id', 'int8', encoders.int64, { source: 'event ecosystem_id' }),
    stored('corporation_id', 'int8', encoders.int64, { source: 'event corporation_id' }),
    stored('version', 'int4', encoders.int32, { source: 'event version' }),
    stored('accepted', 'time', encoders.time('seconds'), { source: 'event now; exported accepted at genesis' }),
    derived('id', 'entry id of the row'),
    derived('version_in_force', 'active_version of the ecosystem at the response block'),
    derived('current', 'version equals version_in_force'),
    derived('in_grace', 'not current and the response block time is before the ecosystem acceptance_deadline'),
  ],
  route: acceptanceRoute,
}

// The network framework: the listed versions in version order and the deadline of the last activation. Network scope.
export const NETWORK_GOVERNANCE: EntityDef = {
  type: NETWORK_GOVERNANCE_TYPE,
  table: 'network_governance',
  key: { kind: 'singleton', parts: [], reusable: false, singleton: NETWORK_KEY },
  deletable: false,
  fields: [
    stored('network_governance_framework_versions', 'int8[]', idList, {
      source: 'genesis network_governance.versions; appended by the network add of a new draft',
    }),
    stored('ngf_acceptance_deadline', 'time', encoders.time('seconds'), {
      nullable: true,
      source: 'genesis network_governance; event acceptance_deadline of the network increase',
    }),
    derived('ngf_version', 'the last listed version whose active_since is set'),
  ],
  route: () => networkRouting(),
}
