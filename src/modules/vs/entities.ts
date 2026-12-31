import { encoders } from '../../core/encode'
import { type EntityDef, type Fields, type RouteHook } from '../../core/types'
import { derived, modifiedField, proxied, stored } from '../_fields'
import { asNumber } from '../_values'
import { vidRefsOfBlock, vidRefsOfStrings } from './vid_history'

export const VERIFIABLE_SERVICE_TYPE = 'VERIFIABLE_SERVICE'

// Events that open or close an identifier row
const VID_EVENTS = new Set(['create_corporation', 'register_verifiable_service', 'rotate_verifiable_identifier'])

// Own entry, its owner, and the identifier rows the event opened or closed. The accounts are the signer's, which the
// writer adds.
export const verifiableServiceRoute: RouteHook = async (ctx, entry, source) => {
  const fields: Fields = entry.fields
  const owner = asNumber(fields.corporation_id)
  let vidRefs: number[] = []
  if (source.origin === 'GENESIS') {
    vidRefs = await vidRefsOfBlock(ctx.trx, entry.entryId, entry.validFrom)
  } else if (source.event && VID_EVENTS.has(source.event.type)) {
    const names = [String(fields.vid), source.event.attrs.former].filter((v): v is string => v !== undefined)
    vidRefs = await vidRefsOfStrings(ctx.trx, entry.entryId, entry.validFrom, names)
  }
  return {
    vsIds: [entry.entryId],
    corporationIds: owner === null ? [] : [owner],
    corpAll: false,
    vidRefs,
    accounts: [],
    exchangeId: null,
    network: false,
  }
}

// VS-QRY-1/-2 object. The id is the entry id; `creation_fee` is read from the creating item, `budget` from the node.
export const VERIFIABLE_SERVICE: EntityDef = {
  type: VERIFIABLE_SERVICE_TYPE,
  table: 'verifiable_service',
  key: { kind: 'chain_id', parts: ['id'], reusable: false },
  deletable: false,
  fields: [
    stored('id', 'int8', encoders.int64, { source: 'event vs_id' }),
    stored('corporation_id', 'int8', encoders.int64, { source: 'event corporation_id; the owner of vs_id on update' }),
    stored('vid', 'text', encoders.text, { source: 'event vid' }),
    stored('reserved_vid', 'text', encoders.text, {
      nullable: true,
      source: 'event reserved_vid of an update, former of a rotation; genesis reserved_vid',
    }),
    stored('vs_account', 'text', encoders.text, { source: 'event vs_account, absent is ""' }),
    stored('msg_types', 'text[]', encoders.json, { source: 'decoded vs_account_msg_types, MsgType names' }),
    stored('period', 'int8', encoders.duration, { nullable: true, source: 'decoded vs_account_period, seconds' }),
    stored('spend_limit', 'jsonb', encoders.json, {
      source: 'decoded vs_account_spend_limit, Coin[]; genesis vs_account_budgets row',
    }),
    stored('fee_spend_limit', 'jsonb', encoders.json, { source: 'decoded vs_account_fee_spend_limit, Coin[]' }),
    stored('created', 'time', encoders.time('seconds'), { source: 'event now' }),
    modifiedField(),
    derived('creation_fee', 'creation_fee attribute of the registration item; null for any other entry'),
    derived('corporation_identifier', 'the entry is vs_id of its owner at the response block'),
    derived('former_vids', 'vid_history rows with an open transition window at the response block'),
    derived('ecosystem_ids', 'ecosystems whose vs_id is the entry at the response block, ascending'),
    derived('fee_allowance', 'VS_ACCOUNT fee grant of the owner whose grantee is vs_account at the response block'),
    proxied('budget', 'GET /vs/v1/get?id={vs_id} at the response block'),
  ],
  route: verifiableServiceRoute,
}
